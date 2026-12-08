/**
 * Interop: stock `git` clones and fetches from a server assembled from the
 * published package alone.
 *
 * Everything the server side imports comes through `src/index.ts` — the same
 * barrel npm ships — so this is the claim "`@chr33s/git` serves upload-pack"
 * made by a consumer's route rather than by this repository's own host. The
 * `node:http` glue below is that consumer's, not the library's.
 *
 * Skipped when `git` is not on PATH.
 */
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import * as fs from "node:fs/promises";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { Readable } from "node:stream";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, it } from "@effect/vitest";

import { Effect, Layer, ManagedRuntime } from "effect";

import { Memory, Repository, UploadPack } from "../index.ts";
import { hasGit } from "../testing/Git.ts";

const execFileAsync = promisify(execFile);

/** Async: the server runs on this event loop, so a blocking git would deadlock. */
const git = async (cwd: string, ...args: string[]): Promise<string> => {
  const result = await execFileAsync("git", ["-c", "init.defaultBranch=main", ...args], {
    cwd,
    encoding: "utf8",
    env: { ...process.env, GIT_TERMINAL_PROMPT: "0", GIT_CONFIG_GLOBAL: "/dev/null" },
  });
  return result.stdout;
};

const author = { name: "Alice", email: "alice@example.com", at: new Date(1.7e12), offset: 0 };

describe.skipIf(!hasGit)("UploadPack interop with git", () => {
  const runtime = ManagedRuntime.make(
    Repository.layer.pipe(Layer.provide(Repository.hooksNoop), Layer.provide(Memory.stores)),
  );
  let options: UploadPack.Options = {};
  let server: http.Server;
  let base: string;
  let root: string;
  const statuses: number[] = [];

  beforeAll(async () => {
    root = await fs.mkdtemp(path.join(os.tmpdir(), "git-upload-pack-interop-"));
    server = http.createServer((incoming, outgoing) => {
      const headers = new Headers();
      // `rawHeaders` alternates names and values, every one a string.
      for (let index = 0; index + 1 < incoming.rawHeaders.length; index += 2) {
        headers.append(incoming.rawHeaders[index]!, incoming.rawHeaders[index + 1]!);
      }
      const init: RequestInit & { duplex?: "half" } = { method: incoming.method ?? "GET", headers };
      if (incoming.method === "POST") {
        // SAFETY: node's web stream and the DOM's are the same stream at
        // runtime; only their declared chunk types differ.
        init.body = Readable.toWeb(incoming) as ReadableStream<Uint8Array>;
        init.duplex = "half";
      }
      const request = new Request(`http://${headers.get("host")}${incoming.url}`, init);
      void runtime
        .runPromise(
          UploadPack.handle(request, options).pipe(
            Effect.catch((error) =>
              Effect.succeed(
                new Response(`${error._tag}: ${JSON.stringify(error)}`, { status: 400 }),
              ),
            ),
          ),
        )
        .then(async (response) => {
          const answer = response ?? new Response("not found", { status: 404 });
          statuses.push(answer.status);
          outgoing.writeHead(answer.status, Object.fromEntries(answer.headers));
          outgoing.end(new Uint8Array(await answer.arrayBuffer()));
        });
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    // SAFETY: a TCP listener's address is an `AddressInfo`, never a pipe path.
    base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  afterAll(async () => {
    await new Promise((resolve) => server.close(resolve));
    await runtime.dispose();
    await fs.rm(root, { recursive: true, force: true });
  });

  const commit = (branch: string, name: string) =>
    runtime.runPromise(
      Effect.gen(function* () {
        const repository = yield* Repository.Repository;
        const blob = yield* repository.writeBlob(new TextEncoder().encode(`${name}\n`));
        const tree = yield* repository.writeTree([{ mode: "100644", name: "file.txt", oid: blob }]);
        return yield* repository.commit({ branch, tree, message: name, author });
      }),
    );

  it.live.each(["0", "2"])("clones, fetches and deepens over protocol v%s", (version) =>
    Effect.promise(async () => {
      options = {};
      const v = ["-c", `protocol.version=${version}`];
      const first = await commit("main", `one-${version}`);
      const second = await commit("main", `two-${version}`);

      const work = path.join(root, `clone-v${version}`);
      await git(root, ...v, "clone", "--quiet", `${base}/repo.git`, work);
      assert.equal(await fs.readFile(path.join(work, "file.txt"), "utf8"), `two-${version}\n`);
      assert.equal((await git(work, "rev-parse", "HEAD")).trim(), second);
      assert.equal((await git(work, "rev-parse", "HEAD~1")).trim(), first);
      await git(work, "fsck", "--strict");

      // Incremental: the client offers what it has and gets only the rest.
      const third = await commit("main", `three-${version}`);
      await git(work, ...v, "fetch", "--quiet", "origin");
      assert.equal((await git(work, "rev-parse", "origin/main")).trim(), third);
      assert.equal((await git(work, "status", "--porcelain=v2", "--branch")).includes("-1"), true);

      // Shallow, then completed.
      const shallow = path.join(root, `shallow-v${version}`);
      await git(root, ...v, "clone", "--quiet", "--depth", "1", `${base}/repo.git`, shallow);
      assert.equal((await git(shallow, "rev-list", "--count", "HEAD")).trim(), "1");
      await git(shallow, ...v, "fetch", "--quiet", "--depth", "2", "origin");
      assert.equal((await git(shallow, "rev-list", "--count", "HEAD")).trim(), "2");
      // `--deepen` is relative, which is not served: git must be told so, not
      // handed a fetch that succeeds having deepened nothing.
      await assert.rejects(git(shallow, ...v, "fetch", "--quiet", "--deepen", "1", "origin"));
      assert.equal((await git(shallow, "rev-list", "--count", "HEAD")).trim(), "2");
      await git(shallow, ...v, "fetch", "--quiet", "--unshallow", "origin");
      await git(shallow, "fsck", "--strict");
      assert.equal(
        (await git(shallow, "rev-list", "--count", "HEAD")).trim(),
        (await git(work, "rev-list", "--count", "origin/main")).trim(),
      );
    }),
  );

  it.live.each(["0", "2"])("serves stock git under wants: tips, v%s", (version) =>
    Effect.promise(async () => {
      options = { wants: "tips", visible: (name) => name !== "refs/heads/secret" };
      const v = ["-c", `protocol.version=${version}`];
      const tip = await commit("main", `tips-${version}`);
      const secret = await commit("secret", `secret-${version}`);

      const work = path.join(root, `tips-v${version}`);
      await git(root, ...v, "clone", "--quiet", `${base}/repo`, work);
      assert.equal((await git(work, "rev-parse", "HEAD")).trim(), tip);
      assert.equal((await git(work, "branch", "-r")).includes("secret"), false);

      // Knowing the oid is not enough: git is told no, and gets no objects.
      await assert.rejects(git(work, ...v, "fetch", "--quiet", "origin", secret));
      await assert.rejects(git(work, "cat-file", "-e", secret));
    }),
  );

  it.live("answered every request git made without a server error", () =>
    Effect.sync(() => {
      assert.ok(statuses.length > 0);
      assert.deepEqual(
        statuses.filter((status) => status >= 500),
        [],
      );
    }),
  );
});
