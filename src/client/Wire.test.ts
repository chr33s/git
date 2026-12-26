/**
 * `pushObjects`, proved against the server we serve and the git binary.
 *
 * The objects are built with the `Format` encoders alone — no `Repository`,
 * which is the whole point of the wire path — and `git clone` afterwards is
 * the independent reader that says what arrived is what was meant.
 */
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, it } from "@effect/vitest";

import { Effect, Layer, Predicate, Schema, Stream } from "effect";

import { Invalid } from "../git/Error.ts";
import { encodeCommit, encodeTree, hashObject } from "../git/Format.ts";
import { stores } from "../git/Node.ts";
import * as GitRepository from "../git/Repository.ts";
import { Repository } from "../git/Repository.ts";
import type { Oid, RawObject } from "../git/Store.ts";
import { serve, type Server } from "../host/Node.ts";
import { hasGit } from "../testing/Git.ts";
import { discover, isStale, pushObjects, receivePack, writeCommit, writeTree } from "./Wire.ts";

const execFileAsync = promisify(execFile);
const encoder = new TextEncoder();

const signature = {
  name: "Bot",
  email: "bot@example.com",
  at: new Date(1_700_000_000_000),
  offset: 0,
};

let root: string;
let server: Server;

beforeAll(async () => {
  root = await fs.mkdtemp(path.join(os.tmpdir(), "client-wire-"));
  server = await serve({ root, allowAnonymousWrites: true });
});

afterAll(async () => {
  await server.close();
  await fs.rm(root, { recursive: true, force: true });
});

/** One commit holding one file, as the three objects a pack needs. */
const snapshot = Effect.fn(function* (content: string, parents: ReadonlyArray<Oid> = []) {
  const blob: RawObject = { type: "blob", data: encoder.encode(content) };
  const blobOid = yield* hashObject(blob);
  const tree: RawObject = {
    type: "tree",
    data: encodeTree([{ mode: "100644", name: "file.txt", oid: blobOid }]),
  };
  const treeOid = yield* hashObject(tree);
  const commit: RawObject = {
    type: "commit",
    data: encodeCommit({
      tree: treeOid,
      parents,
      author: signature,
      committer: signature,
      message: `${content}\n`,
    }),
  };
  return { oid: yield* hashObject(commit), objects: [blob, tree, commit] };
});

const serverRef = (repo: string, name: string) =>
  Effect.gen(function* () {
    return yield* (yield* Repository).resolve(name);
  }).pipe(
    Effect.provide(
      GitRepository.layer.pipe(
        Layer.provide(GitRepository.hooksNoop),
        Layer.provide(stores(path.join(root, repo))),
      ),
    ),
  );

describe("Wire.pushObjects", () => {
  it.effect("creates a ref from objects alone, then fast-forwards it", () =>
    Effect.gen(function* () {
      const url = `${server.url}/wire`;
      const first = yield* snapshot("one");
      const created = yield* pushObjects({ url, ref: "refs/heads/main", ...first, expected: null });
      assert.deepEqual(created, { ref: "refs/heads/main", ok: true });
      assert.equal(yield* serverRef("wire", "refs/heads/main"), first.oid);

      const second = yield* snapshot("two", [first.oid]);
      const moved = yield* pushObjects({
        url,
        ref: "refs/heads/main",
        ...second,
        expected: first.oid,
      });
      assert.deepEqual(moved, { ref: "refs/heads/main", ok: true });

      const again = yield* pushObjects({ url, ref: "refs/heads/main", ...second });
      assert.deepEqual(again, { ref: "refs/heads/main", ok: true, reason: "up to date" });

      if (!hasGit) return;
      const work = path.join(root, "work-wire");
      yield* Effect.promise(() =>
        execFileAsync("git", ["clone", "--quiet", url, work], {
          env: { ...process.env, GIT_TERMINAL_PROMPT: "0" },
        }),
      );
      assert.equal(
        yield* Effect.promise(() => fs.readFile(path.join(work, "file.txt"), "utf8")),
        "two",
      );
    }),
  );

  it.effect("refuses a stale lease before sending anything", () =>
    Effect.gen(function* () {
      const url = `${server.url}/lease`;
      const first = yield* snapshot("one");
      yield* pushObjects({ url, ref: "refs/heads/main", ...first });

      const other = yield* snapshot("other");
      const refused = yield* pushObjects({ url, ref: "refs/heads/main", ...other, expected: null });
      assert.deepEqual(refused, {
        ref: "refs/heads/main",
        ok: false,
        reason: "stale remote value",
      });
      assert.equal(yield* serverRef("lease", "refs/heads/main"), first.oid);
    }),
  );

  it.effect("refuses a short ref name rather than guessing its namespace", () =>
    Effect.gen(function* () {
      const { objects, oid } = yield* snapshot("short");
      const error = yield* pushObjects({
        url: `${server.url}/short`,
        ref: "releases/abc",
        oid,
        objects,
      }).pipe(Effect.flip);
      assert.ok(Schema.is(Invalid)(error));
      assert.equal(error.field, "ref");
    }),
  );

  it.effect("fails when the target object is not among the objects", () =>
    Effect.gen(function* () {
      const { objects, oid } = yield* snapshot("orphan");
      const error = yield* pushObjects({
        url: `${server.url}/missing`,
        ref: "refs/heads/main",
        oid,
        objects: objects.slice(0, 2),
      }).pipe(Effect.flip);
      assert.ok(Schema.is(Invalid)(error));
      assert.equal(error.field, "objects");
    }),
  );

  it.effect("deletes a ref when pushObjects is given oid: null", () =>
    Effect.gen(function* () {
      const url = `${server.url}/delete`;
      const first = yield* snapshot("one");
      const other = yield* snapshot("other");
      yield* pushObjects({ url, ref: "refs/heads/feature", ...first });
      assert.equal(yield* serverRef("delete", "refs/heads/feature"), first.oid);

      const stale = yield* pushObjects({
        url,
        ref: "refs/heads/feature",
        oid: null,
        expected: other.oid,
      });
      assert.deepEqual(stale, {
        ref: "refs/heads/feature",
        ok: false,
        reason: "stale remote value",
      });
      assert.equal(yield* serverRef("delete", "refs/heads/feature"), first.oid);

      const deleted = yield* pushObjects({
        url,
        ref: "refs/heads/feature",
        oid: null,
        expected: first.oid,
      });
      assert.deepEqual(deleted, { ref: "refs/heads/feature", ok: true });
      assert.equal(yield* serverRef("delete", "refs/heads/feature"), null);

      const alreadyGone = yield* pushObjects({
        url,
        ref: "refs/heads/feature",
        oid: null,
        expected: null,
      });
      assert.deepEqual(alreadyGone, {
        ref: "refs/heads/feature",
        ok: true,
        reason: "up to date",
      });

      const staleAbsent = yield* pushObjects({
        url,
        ref: "refs/heads/feature",
        oid: null,
        expected: first.oid,
      });
      assert.deepEqual(staleAbsent, {
        ref: "refs/heads/feature",
        ok: false,
        reason: "stale remote value",
      });

      yield* pushObjects({ url, ref: "refs/heads/feature", ...other });
      const unconditional = yield* pushObjects({ url, ref: "refs/heads/feature", oid: null });
      assert.deepEqual(unconditional, { ref: "refs/heads/feature", ok: true });
      assert.equal(yield* serverRef("delete", "refs/heads/feature"), null);
    }),
  );
});

describe("Wire.writeTree", () => {
  it.effect("builds nested trees git reads back byte for byte", () =>
    Effect.gen(function* () {
      const url = `${server.url}/tree`;
      const files = {
        "readme.md": "# hi\n",
        "src/a.ts": "a",
        "src/a/b.ts": encoder.encode("b"),
        "src-x/c.ts": "c",
      };
      const { tree, objects } = yield* writeTree(files);
      const commit = yield* writeCommit({ tree, parents: [], message: "init", author: signature });
      const pushed = yield* pushObjects({
        url,
        ref: "refs/heads/main",
        oid: commit.oid,
        objects: [commit.object, ...objects],
        expected: null,
      });
      assert.deepEqual(pushed, { ref: "refs/heads/main", ok: true });

      if (!hasGit) return;
      const work = path.join(root, "work-tree");
      yield* Effect.promise(() =>
        execFileAsync("git", ["clone", "--quiet", url, work], {
          env: { ...process.env, GIT_TERMINAL_PROMPT: "0" },
        }),
      );
      const git = (...args: string[]) =>
        Effect.promise(() => execFileAsync("git", ["-C", work, ...args])).pipe(
          Effect.map(({ stdout }) => stdout.trim()),
        );
      // git re-hashes the checkout: a tree whose entries sort or encode
      // differently from git's would come back with another oid.
      yield* git("add", "-A");
      assert.equal(yield* git("write-tree"), tree);
      assert.equal(yield* git("fsck", "--strict", "--no-progress"), "");
      assert.equal(yield* git("log", "-1", "--format=%B"), "init");
      for (const [file, content] of Object.entries(files)) {
        assert.equal(
          yield* Effect.promise(() => fs.readFile(path.join(work, file), "utf8")),
          Predicate.isString(content) ? content : new TextDecoder().decode(content),
        );
      }
    }),
  );

  it.effect("writes the empty tree for no files", () =>
    Effect.gen(function* () {
      const { tree } = yield* writeTree({});
      assert.equal(tree, "4b825dc642cb6eb9a060e54bf8d69288fbee4904");
    }),
  );

  it.effect("refuses a path that is both a file and a directory, or not content", () =>
    Effect.gen(function* () {
      const cases: ReadonlyArray<Record<string, string>> = [
        { a: "x", "a/b": "y" },
        { "a/b": "y", a: "x" },
        { ".git/config": "x" },
        { "../x": "x" },
      ];
      for (const files of cases) {
        const error = yield* writeTree(files).pipe(Effect.flip);
        assert.ok(Schema.is(Invalid)(error));
        assert.equal(error.field, "path");
      }
    }),
  );
});

describe("Wire.isStale", () => {
  it.effect("reads a lost compare-and-swap as stale, from the lease and the remote", () =>
    Effect.gen(function* () {
      const url = `${server.url}/stale`;
      const first = yield* snapshot("one");
      yield* pushObjects({ url, ref: "refs/heads/main", ...first });

      const other = yield* snapshot("other");
      const leased = yield* pushObjects({ url, ref: "refs/heads/main", ...other, expected: null });
      assert.ok(isStale(leased));

      // The remote's own refusal: a delete that names an old value it does not hold.
      const [refused] = yield* receivePack({
        advertisement: yield* discover({ url }),
        commands: [{ ref: "refs/heads/main", old: other.oid, next: null }],
        pack: Stream.empty,
      });
      assert.ok(refused !== undefined && !refused.ok);
      assert.ok(isStale(refused), refused.reason ?? "no reason");
      assert.equal(yield* serverRef("stale", "refs/heads/main"), first.oid);

      assert.ok(!isStale({ ref: "refs/heads/main", ok: true }));
      assert.ok(!isStale({ ref: "refs/heads/main", ok: false, reason: "cannot lock ref" }));
    }),
  );
});
