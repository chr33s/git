/**
 * Integration: stock `git` over the real OpenSSH client into real workerd.
 * The Worker's `connect()` ends SSH and relays each exec to the repository's
 * Durable Object over RPC — the path a Spectrum application with a Worker
 * origin takes in production.
 *
 * Skipped without `git` and `ssh` on PATH.
 */
import assert from "node:assert/strict";
import { execFile, execFileSync } from "node:child_process";
import * as fs from "node:fs/promises";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, it } from "@effect/vitest";
import { Effect, Predicate } from "effect";
import { createTestHarness, type TestHarness } from "wrangler";

import { generate } from "../crypto/SshSignature.ts";
import { gitEnv, hasGit } from "../testing/Git.ts";
import { realGit } from "../testing/GitSsh.node.ts";
import { opensshPrivateKey } from "../testing/Hub.ts";
import config from "../../wrangler.test.json" with { type: "json" };

const hasSsh = (() => {
  try {
    execFileSync("ssh", ["-V"], { stdio: "ignore" });
    return true;
  } catch {
    return false;
  }
})();

const execFileAsync = promisify(execFile);

const freePort = () =>
  new Promise<number>((resolve, reject) => {
    const server = net.createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      server.close(() =>
        address !== null && !Predicate.isString(address)
          ? resolve(address.port)
          : reject(new Error("no port")),
      );
    });
  });

describe.skipIf(!hasGit || !hasSsh)("git over ssh, workerd", { timeout: 120_000 }, () => {
  let harness: TestHarness;
  let root = "";
  let key = "";
  let base = "";

  beforeAll(async () => {
    root = await fs.mkdtemp(path.join(os.tmpdir(), "ssh-workerd-"));
    key = path.join(root, "client_key");
    await fs.writeFile(
      key,
      opensshPrivateKey(await Effect.runPromise(generate("client")), "client"),
      { mode: 0o600 },
    );
    const port = await freePort();
    harness = createTestHarness({
      workers: [
        {
          config: {
            ...config,
            connect: [{ protocol: "tcp", port }],
            vars: {
              ALLOW_ANONYMOUS_WRITES: "1",
              SSH_HOST_KEY: opensshPrivateKey(await Effect.runPromise(generate("host")), "host"),
            },
          },
        },
      ],
    });
    await harness.listen();
    base = `ssh://git@127.0.0.1:${port}`;
  }, 120_000);

  afterAll(async () => {
    await harness?.close();
    await fs.rm(root, { recursive: true, force: true });
  });

  const sshCommand = () =>
    [
      "ssh",
      "-F /dev/null",
      `-i "${key}"`,
      "-o IdentitiesOnly=yes",
      "-o BatchMode=yes",
      "-o StrictHostKeyChecking=no",
      "-o UserKnownHostsFile=/dev/null",
      "-o LogLevel=ERROR",
    ].join(" ");

  const git = async (cwd: string, ...args: string[]) =>
    (
      await execFileAsync("git", ["-c", "user.name=T", "-c", "user.email=t@e.com", ...args], {
        cwd,
        encoding: "utf8",
        env: { ...gitEnv, GIT_SSH_COMMAND: sshCommand() },
      })
    ).stdout;

  it("pushes, clones and fetches through the Worker and the repository's DO", async () => {
    const repo = `repo-${crypto.randomUUID()}`;
    const work = path.join(root, `work-${repo}`);
    await fs.mkdir(work);
    await git(work, "init", "-q", "-b", "main");
    const commit = async (name: string) => {
      await fs.writeFile(path.join(work, `${name}.txt`), `${name}\n`);
      await git(work, "add", ".");
      await git(work, "commit", "-q", "-m", name);
    };
    // Enough objects that the push is kept as a pack.
    for (const name of ["one", "two", "three"]) await commit(name);
    await git(work, "push", "-q", `${base}/${repo}`, "main");

    const clone = path.join(root, `clone-${repo}`);
    await git(root, "-c", "protocol.version=2", "clone", "-q", `${base}/${repo}.git`, clone);
    assert.equal(await git(clone, "rev-parse", "HEAD"), await git(work, "rev-parse", "main"));

    await commit("four");
    await git(work, "push", "-q", `${base}/${repo}`, "main");
    await git(clone, "-c", "protocol.version=2", "fetch", "-q", "origin");
    assert.equal(
      await git(clone, "rev-parse", "origin/main"),
      await git(work, "rev-parse", "main"),
    );
    await git(clone, "fsck", "--strict");
  });

  it("clones with stateful protocol v0", async () => {
    const repo = `repo-${crypto.randomUUID()}`;
    const work = path.join(root, `work-${repo}`);
    await fs.mkdir(work);
    await git(work, "init", "-q", "-b", "main");
    await fs.writeFile(path.join(work, "one.txt"), "one\n");
    await git(work, "add", ".");
    await git(work, "commit", "-q", "-m", "one");
    await git(work, "push", "-q", `${base}/${repo}`, "main");

    const clone = path.join(root, `v0-${repo}`);
    await git(root, "-c", "protocol.version=0", "clone", "-q", `${base}/${repo}`, clone);
    assert.equal(await git(clone, "rev-parse", "HEAD"), await git(work, "rev-parse", "main"));
  });
});

describe.skipIf(!hasGit)("ssh:// remote from workerd", { timeout: 120_000 }, () => {
  let harness: TestHarness;
  let root = "";
  let server: Awaited<ReturnType<typeof realGit>>;
  let base = "";

  beforeAll(async () => {
    root = await fs.mkdtemp(path.join(os.tmpdir(), "ssh-outbound-"));
    const work = path.join(root, "work");
    execFileSync("git", ["init", "-q", "-b", "main", work], { env: gitEnv });
    for (const name of ["one", "two"]) {
      await fs.writeFile(path.join(work, `${name}.txt`), `${name}\n`);
      execFileSync("git", ["add", "."], { cwd: work, env: gitEnv });
      execFileSync("git", ["commit", "-q", "-m", name], { cwd: work, env: gitEnv });
    }
    execFileSync("git", ["clone", "-q", "--bare", work, path.join(root, "remote.git")], {
      env: gitEnv,
    });
    server = await realGit(root);
    harness = createTestHarness({
      workers: [
        {
          config: {
            ...config,
            vars: {
              ALLOW_ANONYMOUS_WRITES: "1",
              HARNESS_SSH_TRUSTED: `127.0.0.1:${server.port}`,
            },
          },
        },
      ],
    });
    base = (await harness.listen()).url.toString().replace(/\/$/, "");
  }, 120_000);

  afterAll(async () => {
    await harness?.close();
    await server?.close();
    await fs.rm(root, { recursive: true, force: true });
  });

  const post = async (
    route: string,
    body: Readonly<Record<string, string | ReadonlyArray<string>>>,
  ) => {
    const response = await fetch(`${base}/${route}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
    });
    return { status: response.status, text: await response.text() };
  };

  it("fetches a registered ssh:// remote over cloudflare:sockets", async () => {
    const repo = `repo-${crypto.randomUUID()}`;
    const key = opensshPrivateKey(await Effect.runPromise(generate("client")), "client");
    const added = await post(`${repo}/remotes`, {
      name: "up",
      url: `ssh://git@127.0.0.1:${server.port}/remote.git`,
      key,
      host_keys: [server.hostKey],
    });
    assert.equal(added.status, 200, added.text);

    const fetched = await post(`${repo}/fetch`, { name: "up" });
    assert.equal(fetched.status, 200, fetched.text);
    const tip = execFileSync("git", ["rev-parse", "main"], {
      cwd: path.join(root, "remote.git"),
      encoding: "utf8",
    }).trim();
    assert.match(fetched.text, new RegExp(`"refs/remotes/up/main"[^}]*"${tip}"`));
  });

  it("refuses a destination the allowlist does not name", async () => {
    const repo = `repo-${crypto.randomUUID()}`;
    const key = opensshPrivateKey(await Effect.runPromise(generate("client")), "client");
    await post(`${repo}/remotes`, {
      name: "up",
      url: `ssh://git@127.0.0.1:${server.port + 1}/remote.git`,
      key,
      host_keys: [server.hostKey],
    });
    const fetched = await post(`${repo}/fetch`, { name: "up" });
    assert.equal(fetched.status, 400, fetched.text);
    assert.match(fetched.text, /outbound network policy/);
  });
});
