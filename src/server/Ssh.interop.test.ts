/**
 * Interop: stock `git` clones, fetches and pushes over `ssh://` with
 * `Ssh.serve` on the far end. `GIT_SSH_COMMAND` runs `SshExec.node.ts`, which
 * serves the exec on stdio, so this proves the protocol, not SSH itself.
 *
 * Skipped when `git` is not on PATH.
 */
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { afterEach, beforeEach, describe, it } from "@effect/vitest";

import { gitEnv, gitIn, hasGit } from "../testing/Git.ts";

const fixture = path.resolve("src/testing/SshExec.node.ts");

const env: NodeJS.ProcessEnv = {
  ...gitEnv,
  GIT_SSH_COMMAND: `"${process.execPath}" "${fixture}"`,
  // OpenSSH-style arguments, which carry `GIT_PROTOCOL`; the default variant
  // probe would spawn the fixture once more per command.
  GIT_SSH_VARIANT: "ssh",
};

/** `git` with the fixture as its ssh; `stderr` is returned on failure. */
const git = (cwd: string, ...args: string[]): string =>
  execFileSync("git", ["-c", "user.name=T", "-c", "user.email=t@e.com", ...args], {
    cwd,
    encoding: "utf8",
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });

describe.skipIf(!hasGit)("git over ssh", { timeout: 60_000 }, () => {
  let root = "";
  let remote = "";
  let url = "";
  let work = "";

  beforeEach(async () => {
    root = await fs.mkdtemp(path.join(os.tmpdir(), "ssh-interop-"));
    remote = path.join(root, "remote.git");
    url = `ssh://host${remote}`;
    work = path.join(root, "work");
    gitIn(root)("init", "-q", "--bare", "-b", "main", remote);
    gitIn(root)("init", "-q", "-b", "main", work);
  });

  afterEach(async () => {
    await fs.rm(root, { recursive: true, force: true });
  });

  /** `count` commits on the work tree's current branch, each with its own file. */
  const commits = async (count: number, prefix: string) => {
    for (let index = 0; index < count; index++) {
      await fs.writeFile(path.join(work, `${prefix}-${index}.txt`), `${prefix} ${index}\n`);
      git(work, "add", ".");
      git(work, "commit", "-q", "-m", `${prefix} ${index}`);
    }
  };

  it("pushes a history git's own fsck accepts", async () => {
    // Enough objects that the pack is kept as a pack rather than exploded.
    await commits(4, "a");
    git(work, "push", "-q", url, "main");

    gitIn(remote)("fsck", "--strict");
    assert.equal(gitIn(remote)("rev-parse", "main"), git(work, "rev-parse", "main"));
    const packs = await fs.readdir(path.join(remote, "objects", "pack"));
    assert.equal(packs.filter((name) => name.endsWith(".pack")).length, 1, packs.join(", "));
  });

  it("clones and fetches with protocol v2", async () => {
    await commits(2, "a");
    git(work, "push", "-q", url, "main");

    const clone = path.join(root, "clone");
    git(root, "-c", "protocol.version=2", "clone", "-q", url, clone);
    assert.equal(git(clone, "rev-parse", "HEAD"), git(work, "rev-parse", "main"));
    assert.equal(git(clone, "show", "HEAD:a-1.txt"), "a 1\n");

    // Incremental: the second fetch negotiates against what the clone has.
    await commits(2, "b");
    git(work, "push", "-q", url, "main");
    git(clone, "-c", "protocol.version=2", "fetch", "-q", "origin");
    assert.equal(git(clone, "rev-parse", "origin/main"), git(work, "rev-parse", "main"));
    git(clone, "fsck", "--strict");
  });

  it("lists refs with protocol v2", async () => {
    await commits(1, "a");
    git(work, "push", "-q", url, "main", "main:refs/heads/topic");
    const listed = git(root, "-c", "protocol.version=2", "ls-remote", url, "refs/heads/*");
    const tip = git(work, "rev-parse", "main").trim();
    assert.equal(listed, `${tip}\trefs/heads/main\n${tip}\trefs/heads/topic\n`);
  });

  it("deletes a branch with a push that sends no pack", async () => {
    await commits(1, "a");
    git(work, "push", "-q", url, "main", "main:refs/heads/topic");
    git(work, "push", "-q", url, ":refs/heads/topic");
    assert.equal(gitIn(remote)("for-each-ref", "--format=%(refname)"), "refs/heads/main\n");
  });

  it("accepts an up-to-date push, which sends only a flush", async () => {
    await commits(1, "a");
    git(work, "push", "-q", url, "main");
    git(work, "push", "-q", url, "main");
    assert.equal(gitIn(remote)("rev-parse", "main"), git(work, "rev-parse", "main"));
  });

  it("clones, fetches and shallow-clones with stateful protocol v0", async () => {
    await commits(3, "a");
    git(work, "push", "-q", url, "main");
    const v0 = (...args: string[]) => git(root, "-c", "protocol.version=0", ...args);

    const clone = path.join(root, "clone");
    v0("clone", "-q", url, clone);
    assert.equal(git(clone, "rev-parse", "HEAD"), git(work, "rev-parse", "main"));

    // A clone holding history the remote never saw offers it as haves first,
    // so the negotiation runs several rounds before it finds the common base.
    git(clone, "checkout", "-q", "-b", "local");
    for (let index = 0; index < 80; index++) {
      git(clone, "commit", "-q", "--allow-empty", "-m", `local ${index}`);
    }
    await commits(1, "b");
    git(work, "push", "-q", url, "main");
    git(clone, "-c", "protocol.version=0", "fetch", "-q", "origin");
    assert.equal(git(clone, "rev-parse", "origin/main"), git(work, "rev-parse", "main"));
    git(clone, "fsck", "--strict");

    const shallow = path.join(root, "shallow");
    v0("clone", "-q", "--depth", "1", url, shallow);
    assert.equal(
      (await fs.readFile(path.join(shallow, ".git", "shallow"), "utf8")).trim(),
      git(work, "rev-parse", "main").trim(),
    );
  });
});
