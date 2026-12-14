/**
 * Interop: stock `git` over the real OpenSSH client against the Node host's
 * SSH listener. Keys log in by proving possession; the repository's
 * membership decides what each exec may do.
 *
 * Skipped without `git` and `ssh` on PATH.
 */
import assert from "node:assert/strict";
import { execFile, execFileSync, spawn } from "node:child_process";
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { promisify } from "node:util";
import { afterEach, beforeEach, describe, it } from "@effect/vitest";
import { Effect } from "effect";

import { generate } from "../crypto/SshSignature.ts";
import { gitEnv, hasGit } from "../testing/Git.ts";
import { enableHubUnder, opensshPrivateKey } from "../testing/Hub.ts";
import { type Server, serve } from "./Node.ts";

const hasSsh = (() => {
  try {
    execFileSync("ssh", ["-V"], { stdio: "ignore" });
    return true;
  } catch {
    return false;
  }
})();

const execFileAsync = promisify(execFile);

describe.skipIf(!hasGit || !hasSsh)("git over ssh, Node host", { timeout: 60_000 }, () => {
  let root = "";
  let server: Server | undefined;

  beforeEach(async () => {
    root = await fs.mkdtemp(path.join(os.tmpdir(), "ssh-host-"));
  });

  afterEach(async () => {
    await server?.close({ force: true });
    server = undefined;
    await fs.rm(root, { recursive: true, force: true });
  });

  /** A private key file the OpenSSH client will accept. */
  const keyFile = async (name: string, text?: string) => {
    const file = path.join(root, name);
    const key = text ?? opensshPrivateKey(await Effect.runPromise(generate(name)), name);
    await fs.writeFile(file, key, { mode: 0o600 });
    return file;
  };

  const start = async (allowAnonymousWrites: boolean) => {
    const hostKey = opensshPrivateKey(await Effect.runPromise(generate("host")), "host");
    server = await serve({ root, allowAnonymousWrites, ssh: { hostKey } });
    assert.ok(server.sshPort !== undefined);
    return `ssh://git@127.0.0.1:${server.sshPort}`;
  };

  /** Async: the server shares this event loop, so a blocking git would deadlock it. */
  const git = async (cwd: string, key: string, ...args: string[]) => {
    const { stdout } = await execFileAsync(
      "git",
      ["-c", "user.name=T", "-c", "user.email=t@e.com", ...args],
      {
        cwd,
        encoding: "utf8",
        env: {
          ...gitEnv,
          GIT_SSH_COMMAND: [
            "ssh",
            "-F /dev/null",
            `-i "${key}"`,
            "-o IdentitiesOnly=yes",
            "-o BatchMode=yes",
            "-o StrictHostKeyChecking=no",
            "-o UserKnownHostsFile=/dev/null",
            "-o LogLevel=ERROR",
          ].join(" "),
        },
      },
    );
    return stdout;
  };

  const refused = async (run: Promise<unknown>) => {
    try {
      await run;
    } catch (error) {
      return error instanceof Error && "stderr" in error ? String(error.stderr) : String(error);
    }
    assert.fail("expected git to fail");
  };

  const workTree = async (key: string) => {
    const work = path.join(root, "work");
    await fs.mkdir(work);
    await git(work, key, "init", "-q", "-b", "main");
    for (const name of ["one", "two", "three"]) {
      await fs.writeFile(path.join(work, `${name}.txt`), `${name}\n`);
      await git(work, key, "add", ".");
      await git(work, key, "commit", "-q", "-m", name);
    }
    return work;
  };

  it("pushes and clones a repository with no genesis, as `serve --open`", async () => {
    execFileSync("git", ["init", "-q", "--bare", "-b", "main", path.join(root, "scratch")]);
    const base = await start(true);
    const key = await keyFile("anyone");
    const work = await workTree(key);

    await git(work, key, "push", "-q", `${base}/scratch`, "main");
    const clone = path.join(root, "clone");
    await git(root, key, "clone", "-q", `${base}/scratch.git`, clone);
    assert.equal(
      await git(clone, key, "rev-parse", "HEAD"),
      await git(work, key, "rev-parse", "main"),
    );
    execFileSync("git", ["fsck", "--strict"], { cwd: path.join(root, "scratch") });
  });

  it("lets a member push, and refuses a key the repository never granted", async () => {
    execFileSync("git", ["init", "-q", "--bare", "-b", "main", path.join(root, "project")]);
    const hub = await enableHubUnder(root, "project", ["repo.read", "source.push"]);
    const base = await start(false);
    const member = await keyFile("member", opensshPrivateKey(hub.member, "member"));
    const stranger = await keyFile("stranger");
    const work = await workTree(member);

    const stderr = await refused(git(work, stranger, "push", "-q", `${base}/project`, "main"));
    assert.match(stderr, /remote error: SHA256:\S+ is not a member of this repository/);

    await git(work, member, "push", "-q", `${base}/project`, "main");
    const clone = path.join(root, "clone");
    await git(root, member, "clone", "-q", `${base}/project`, clone);
    assert.equal(
      await git(clone, member, "rev-parse", "HEAD"),
      await git(work, member, "rev-parse", "main"),
    );
  });

  it("refuses an exec that is not a git service", async () => {
    await start(true);
    const key = await keyFile("anyone");
    const port = String(server?.sshPort);
    const stderr = await refused(
      execFileAsync("ssh", [
        "-F",
        "/dev/null",
        "-i",
        key,
        "-p",
        port,
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=no",
        "-o",
        "UserKnownHostsFile=/dev/null",
        "-o",
        "LogLevel=ERROR",
        "git@127.0.0.1",
        "id",
      ]),
    );
    assert.match(stderr, /not a git command/);
  });
});

describe.skipIf(!hasGit || !hasSsh)("git+ serve --ssh-port", { timeout: 60_000 }, () => {
  it("serves SSH from flags, and ends an exec that outlives the deadline", async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), "ssh-serve-"));
    const hostKey = path.join(root, "host_key");
    const clientKey = path.join(root, "client_key");
    await fs.writeFile(
      hostKey,
      opensshPrivateKey(await Effect.runPromise(generate("host")), "host"),
      { mode: 0o600 },
    );
    await fs.writeFile(
      clientKey,
      opensshPrivateKey(await Effect.runPromise(generate("client")), "client"),
      { mode: 0o600 },
    );
    execFileSync("git", ["init", "-q", "--bare", "-b", "main", path.join(root, "scratch")]);

    const child = spawn(
      process.execPath,
      [
        path.resolve("src/cli/main.ts"),
        "serve",
        "--root",
        root,
        "--port",
        "0",
        "--open",
        "--ssh-port",
        "0",
        "--ssh-host-key",
        hostKey,
      ],
      {
        cwd: root,
        env: { ...gitEnv, GIT_HTTP_DEADLINE_MS: "1500", GIT_HOSTS: "" },
        stdio: ["ignore", "pipe", "pipe"],
      },
    );
    const completed = new Promise<void>((resolve) => child.once("close", () => resolve()));
    try {
      const port = await new Promise<string>((resolve, reject) => {
        let stdout = "";
        let stderr = "";
        child.stdout.on("data", (chunk: Buffer) => {
          stdout += chunk.toString();
          const found = /git over SSH on ssh:\/\/127\.0\.0\.1:(\d+)\//.exec(stdout)?.[1];
          if (found !== undefined) resolve(found);
        });
        child.stderr.on("data", (chunk: Buffer) => {
          stderr += chunk.toString();
        });
        void completed.then(() => reject(new Error(`serve exited: ${stderr}${stdout}`)));
      });
      const options = [
        "-F",
        "/dev/null",
        "-i",
        clientKey,
        "-p",
        port,
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=no",
        "-o",
        "UserKnownHostsFile=/dev/null",
        "-o",
        "LogLevel=ERROR",
      ];

      // A v2 client that reads the advertisement and then never sends a command.
      const started = Date.now();
      const stalled = spawn(
        "ssh",
        [
          ...options,
          "-o",
          "SetEnv=GIT_PROTOCOL=version=2",
          "git@127.0.0.1",
          "git-upload-pack '/scratch'",
        ],
        {
          stdio: ["pipe", "pipe", "ignore"],
        },
      );
      let advertised = "";
      stalled.stdout.on("data", (chunk: Buffer) => {
        advertised += chunk.toString();
      });
      const code = await new Promise<number | null>((resolve) => stalled.once("close", resolve));
      const elapsed = Date.now() - started;
      assert.match(advertised, /version 2/);
      assert.notEqual(code, 0);
      assert.ok(elapsed >= 1_400 && elapsed < 10_000, `ended after ${elapsed}ms`);
    } finally {
      child.kill("SIGTERM");
      await completed;
      await fs.rm(root, { recursive: true, force: true });
    }
  });
});
