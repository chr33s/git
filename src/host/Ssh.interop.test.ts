/**
 * Interop: stock `git` over the real OpenSSH client against the Node host's
 * SSH listener. Keys log in by proving possession; the repository's
 * membership decides what each exec may do.
 *
 * Skipped without `git` and `ssh` on PATH.
 */
import assert from "node:assert/strict";
import { execFile, execFileSync } from "node:child_process";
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
