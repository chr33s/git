/**
 * Interop: `Fetch.fetchRepository` and `Push.push` over `ssh://`, against
 * real `git upload-pack`/`receive-pack` (behind an in-test `SshServer` that
 * runs the binaries) and against this project's own Node host.
 *
 * Skipped without `git` on PATH.
 */
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import * as fs from "node:fs/promises";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { Readable, Writable } from "node:stream";
import { afterEach, beforeEach, describe, it } from "@effect/vitest";
import { fingerprint, generateEd25519, SshServer } from "@chr33s/ssh";
import { Effect, Layer, Predicate } from "effect";

import { fetchRepository, type FetchResult } from "../client/Fetch.ts";
import { push } from "../client/Push.ts";
import { fingerprint as hostFingerprint, generate } from "../crypto/SshSignature.ts";
import { stores } from "../git/Memory.ts";
import * as GitRepository from "../git/Repository.ts";
import { EMPTY_TREE_OID } from "../git/Format.ts";
import type { Invalid, ObjectNotFound, PackCorrupt, StorageFailure } from "../git/Error.ts";
import { ObjectStore, type Oid, RefStore } from "../git/Store.ts";
import * as Ssh from "../server/Ssh.ts";
import { gitEnv, gitIn, hasGit } from "../testing/Git.ts";
import { opensshPrivateKey } from "../testing/Hub.ts";
import { type Server, serve } from "./Node.ts";
import type { AddressPolicy } from "./Egress.node.ts";
import * as SshClient from "./SshClient.node.ts";

type FetchError = Invalid | PackCorrupt | ObjectNotFound | StorageFailure;

/** An SSH server whose execs are the real `git upload-pack`, on `root`. */
const realGit = async (root: string) => {
  const hostKey = await generateEd25519();
  const ssh = new SshServer({
    hostKeys: [hostKey],
    authMethods: ["publickey"],
    onAuth: (ctx) => ({ ok: ctx.method === "publickey" }),
    onSession: (session) => {
      session.onExec = async (command, channel) => {
        const exec = Ssh.parseExec(command);
        if (exec === null) return channel.exit(128);
        const child = spawn("git", [exec.service.slice(4), path.join(root, exec.path)], {
          env: { ...gitEnv, GIT_PROTOCOL: session.env.get("GIT_PROTOCOL") ?? "" },
          stdio: ["pipe", "pipe", "ignore"],
        });
        const exited = new Promise<number>((resolve) =>
          child.once("close", (code) => resolve(code ?? 1)),
        );
        void channel.stdin.pipeTo(Writable.toWeb(child.stdin)).catch(() => undefined);
        for await (const chunk of child.stdout) await channel.writeStdout(new Uint8Array(chunk));
        await channel.exit(await exited);
      };
    },
  });
  const server = net.createServer((socket) => {
    socket.on("error", () => undefined);
    void ssh
      .handle({
        // SAFETY: node's web streams and the global ones are the same classes.
        readable: Readable.toWeb(socket) as ReadableStream<Uint8Array>,
        // SAFETY: as above.
        writable: Writable.toWeb(socket) as WritableStream<Uint8Array>,
        closed: new Promise<void>((done) => socket.once("close", () => done())),
        close: () => void socket.destroy(),
      })
      .catch(() => undefined)
      .finally(() => socket.destroy());
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && !Predicate.isString(address));
  return {
    port: address.port,
    hostKey: await fingerprint(hostKey.publicBlob),
    close: () => new Promise<void>((resolve) => server.close(() => resolve())),
  };
};

describe.skipIf(!hasGit)("ssh:// client", { timeout: 60_000 }, () => {
  let root = "";
  let identity = "";
  // The servers here listen on loopback, which the default policy refuses.
  let policy: AddressPolicy = { allowPrivate: false, allowLoopback: true };

  beforeEach(async () => {
    root = await fs.mkdtemp(path.join(os.tmpdir(), "ssh-client-"));
    identity = opensshPrivateKey(await Effect.runPromise(generate("client")), "client");
  });

  afterEach(async () => {
    await fs.rm(root, { recursive: true, force: true });
  });

  /** A bare repository with `count` commits on main, made by git. */
  const source = async (count: number) => {
    const work = path.join(root, "work");
    const bare = path.join(root, "remote.git");
    const git = gitIn(root);
    git("init", "-q", "-b", "main", work);
    const commit = async (name: string) => {
      await fs.writeFile(path.join(work, `${name}.txt`), `${name}\n`);
      gitIn(work)("add", ".");
      gitIn(work)("commit", "-q", "-m", name);
    };
    for (let index = 0; index < count; index++) await commit(`c${index}`);
    git("clone", "-q", "--bare", work, bare);
    return {
      bare,
      commit: async (name: string) => {
        await commit(name);
        gitIn(work)("push", "-q", bare, "main");
      },
      tip: () => gitIn(bare)("rev-parse", "main").trim(),
    };
  };

  /** Runs fetches against one set of memory stores. */
  const session = <A, E>(
    hostKeys: ReadonlyArray<string>,
    body: (
      fetch: (url: string, depth?: number) => Effect.Effect<FetchResult, FetchError>,
    ) => Effect.Effect<A, E, ObjectStore | RefStore>,
  ) =>
    Effect.runPromise(
      Effect.gen(function* () {
        const objects = yield* ObjectStore;
        const refs = yield* RefStore;
        return yield* body((url, depth) =>
          fetchRepository({
            url,
            depth,
            stores: { objects, refs },
            ssh: { identity, hostKeys },
          }).pipe(Effect.provide(SshClient.layer(policy))),
        );
      }).pipe(Effect.provide(Layer.fresh(stores))),
    );

  it("clones and fetches incrementally from real git upload-pack", async () => {
    const repo = await source(3);
    const server = await realGit(root);
    try {
      const url = `ssh://git@127.0.0.1:${server.port}/remote.git`;
      await session([server.hostKey], (fetch) =>
        Effect.gen(function* () {
          const refs = yield* RefStore;
          const objects = yield* ObjectStore;
          const first = yield* fetch(url);
          assert.equal(first.defaultBranch, "main");
          assert.equal(yield* refs.read("refs/heads/main"), repo.tip());

          yield* Effect.promise(() => repo.commit("later"));
          yield* fetch(url);
          const tip = repo.tip();
          assert.equal(yield* refs.read("refs/heads/main"), tip);
          // SAFETY: `rev-parse` printed a full object id.
          assert.equal((yield* objects.read(tip as Oid)).type, "commit");
        }),
      );
    } finally {
      await server.close();
    }
  });

  it("fetches a shallow history and records its boundary", async () => {
    const repo = await source(3);
    const server = await realGit(root);
    try {
      const url = `ssh://git@127.0.0.1:${server.port}/remote.git`;
      await session([server.hostKey], (fetch) =>
        Effect.gen(function* () {
          const refs = yield* RefStore;
          yield* fetch(url, 1);
          assert.deepEqual([...(yield* refs.shallow)], [repo.tip()]);
        }),
      );
    } finally {
      await server.close();
    }
  });

  it("refuses a loopback remote under the default outbound policy", async () => {
    await source(1);
    const server = await realGit(root);
    try {
      policy = { allowPrivate: false };
      const url = `ssh://git@127.0.0.1:${server.port}/remote.git`;
      const error = await session([server.hostKey], (fetch) => Effect.flip(fetch(url)));
      assert.equal(error._tag, "Invalid");
      assert.match(error._tag === "Invalid" ? error.reason : "", /outbound network policy/);
    } finally {
      policy = { allowPrivate: false, allowLoopback: true };
      await server.close();
    }
  });

  it("refuses a host whose key is not pinned", async () => {
    await source(1);
    const server = await realGit(root);
    try {
      const url = `ssh://git@127.0.0.1:${server.port}/remote.git`;
      const error = await session(["SHA256:not-this-one"], (fetch) => Effect.flip(fetch(url)));
      assert.equal(error._tag, "Invalid");
    } finally {
      await server.close();
    }
  });

  it("fetches from this project's own Node host", async () => {
    const repo = await source(2);
    await fs.rename(repo.bare, path.join(root, "project"));
    const hostKey = await Effect.runPromise(generate("host"));
    let server: Server | undefined;
    try {
      server = await serve({ root, ssh: { hostKey: opensshPrivateKey(hostKey, "host") } });
      const pinned = await Effect.runPromise(hostFingerprint(hostKey.publicKey));
      const url = `ssh://git@127.0.0.1:${server.sshPort}/project`;
      await session([pinned], (fetch) =>
        Effect.gen(function* () {
          const refs = yield* RefStore;
          yield* fetch(url);
          assert.equal(
            yield* refs.read("refs/heads/main"),
            gitIn(path.join(root, "project"))("rev-parse", "main").trim(),
          );
        }),
      );
    } finally {
      await server?.close({ force: true });
    }
  });

  /** Commits on `main` in a memory repository, then pushes over `url`. */
  const pushFrom = (
    url: string,
    hostKeys: ReadonlyArray<string>,
    refs: (main: Oid) => Parameters<typeof push>[0]["refs"],
  ) =>
    Effect.runPromise(
      Effect.gen(function* () {
        const repository = yield* GitRepository.Repository;
        const author = { name: "T", email: "t@e.com", at: new Date(1.7e12), offset: 0 };
        yield* repository.commit({ branch: "main", tree: EMPTY_TREE_OID, message: "a", author });
        const main = yield* repository.commit({
          branch: "main",
          tree: EMPTY_TREE_OID,
          message: "b",
          author,
        });
        return {
          main,
          results: yield* push({ url, refs: refs(main), ssh: { identity, hostKeys } }),
        };
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            SshClient.layer(policy),
            GitRepository.layer.pipe(
              Layer.provide(GitRepository.hooksNoop),
              Layer.provideMerge(Layer.fresh(stores)),
            ),
          ),
        ),
      ),
    );

  it("pushes to real git receive-pack, and deletes", async () => {
    const bare = path.join(root, "remote.git");
    gitIn(root)("init", "-q", "--bare", "-b", "main", bare);
    const server = await realGit(root);
    try {
      const url = `ssh://git@127.0.0.1:${server.port}/remote.git`;
      const { main, results } = await pushFrom(url, [server.hostKey], () => [
        { local: "refs/heads/main", remote: "refs/heads/main" },
        { local: "refs/heads/main", remote: "refs/heads/topic" },
      ]);
      assert.deepEqual(
        results.map((result) => result.ok),
        [true, true],
      );
      assert.equal(gitIn(bare)("rev-parse", "main").trim(), main);
      gitIn(bare)("fsck", "--strict");

      const deleted = await pushFrom(url, [server.hostKey], () => [
        { local: "refs/heads/topic", remote: "refs/heads/topic", delete: true },
      ]);
      assert.deepEqual(deleted.results, [{ ref: "refs/heads/topic", ok: true }]);
      assert.equal(gitIn(bare)("for-each-ref", "--format=%(refname)"), "refs/heads/main\n");
    } finally {
      await server.close();
    }
  });

  it("pushes to this project's own Node host", async () => {
    gitIn(root)("init", "-q", "--bare", "-b", "main", path.join(root, "project"));
    const hostKey = await Effect.runPromise(generate("host"));
    let server: Server | undefined;
    try {
      server = await serve({
        root,
        allowAnonymousWrites: true,
        ssh: { hostKey: opensshPrivateKey(hostKey, "host") },
      });
      const pinned = await Effect.runPromise(hostFingerprint(hostKey.publicKey));
      const { main, results } = await pushFrom(
        `ssh://git@127.0.0.1:${server.sshPort}/project`,
        [pinned],
        () => [{ local: "refs/heads/main", remote: "refs/heads/main" }],
      );
      assert.deepEqual(results, [{ ref: "refs/heads/main", ok: true }]);
      assert.equal(gitIn(path.join(root, "project"))("rev-parse", "main").trim(), main);
    } finally {
      await server?.close({ force: true });
    }
  });
});
