/**
 * Interop: a registered `ssh://` remote, end to end between two Node hosts.
 * Host B registers host A's SSH address with a key and A's pinned host key,
 * fetches from it through its JSON API, and forwards pushes to it under a
 * `push` sync instruction. Host A is checked with the real `git`.
 *
 * Skipped without `git` on PATH.
 */
import assert from "node:assert/strict";
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { afterEach, beforeEach, describe, it } from "@effect/vitest";
import { Effect } from "effect";

import { fingerprint, generate } from "../crypto/SshSignature.ts";
import { gitEnv, gitIn, hasGit } from "../testing/Git.ts";
import { opensshPrivateKey } from "../testing/Hub.ts";
import { type Server, serve } from "./Node.ts";
import { execFile } from "node:child_process";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);

describe.skipIf(!hasGit)("ssh:// remotes between hosts", { timeout: 60_000 }, () => {
  let root = "";
  let a: Server | undefined;
  let b: Server | undefined;
  let remote = "";
  let register = { key: "", host_keys: [""] };

  beforeEach(async () => {
    root = await fs.mkdtemp(path.join(os.tmpdir(), "ssh-remote-"));
    const rootA = path.join(root, "a");
    const rootB = path.join(root, "b");
    await fs.mkdir(rootA);
    await fs.mkdir(rootB);
    const work = path.join(root, "work");
    gitIn(root)("init", "-q", "-b", "main", work);
    for (const name of ["one", "two"]) {
      await fs.writeFile(path.join(work, `${name}.txt`), `${name}\n`);
      gitIn(work)("add", ".");
      gitIn(work)("commit", "-q", "-m", name);
    }
    gitIn(root)("clone", "-q", "--bare", work, path.join(rootA, "upstream"));
    gitIn(root)("init", "-q", "--bare", "-b", "main", path.join(rootA, "mirror"));
    gitIn(root)("init", "-q", "--bare", "-b", "main", path.join(rootB, "local"));

    const hostKey = await Effect.runPromise(generate("host"));
    a = await serve({
      root: rootA,
      allowAnonymousWrites: true,
      ssh: { hostKey: opensshPrivateKey(hostKey, "host") },
    });
    // B dials A on loopback, which outbound policy refuses unless allowed.
    b = await serve({ root: rootB, allowAnonymousWrites: true, allowLoopbackEgress: true });
    remote = `ssh://git@127.0.0.1:${a.sshPort}`;
    register = {
      key: opensshPrivateKey(await Effect.runPromise(generate("b")), "b"),
      host_keys: [await Effect.runPromise(fingerprint(hostKey.publicKey))],
    };
  });

  afterEach(async () => {
    await b?.close({ force: true });
    await a?.close({ force: true });
    await fs.rm(root, { recursive: true, force: true });
  });

  /** A JSON request body: the remote registration and fetch payloads. */
  type Body = Readonly<Record<string, string | ReadonlyArray<string> | { readonly mode: string }>>;

  const api = async (route: string, body: Body) => {
    const response = await fetch(`${b?.url}/local/${route}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
    });
    return { status: response.status, body: await response.text() };
  };

  it("fetches from a registered ssh:// remote through the API", async () => {
    const added = await api("remotes", { name: "up", url: `${remote}/upstream`, ...register });
    assert.equal(added.status, 200, added.body);

    const fetched = await api("fetch", { name: "up" });
    assert.equal(fetched.status, 200, fetched.body);
    assert.equal(
      gitIn(path.join(root, "b", "local"))("rev-parse", "refs/remotes/up/main").trim(),
      gitIn(path.join(root, "a", "upstream"))("rev-parse", "main").trim(),
    );
  });

  it("forwards a push to a registered ssh:// mirror", async () => {
    const added = await api("remotes", {
      name: "mirror",
      url: `${remote}/mirror`,
      ...register,
      sync: { mode: "push" },
    });
    assert.equal(added.status, 200, added.body);

    await execFileAsync("git", ["push", "-q", `${b?.url}/local`, "main"], {
      cwd: path.join(root, "work"),
      env: gitEnv,
    });
    const tip = gitIn(path.join(root, "work"))("rev-parse", "main").trim();
    // Forwarding runs after the push is acknowledged, in the background.
    const mirror = path.join(root, "a", "mirror");
    for (let attempt = 0; attempt < 100; attempt++) {
      const held = await execFileAsync("git", ["rev-parse", "--verify", "-q", "main"], {
        cwd: mirror,
        env: gitEnv,
      }).catch(() => null);
      if (held?.stdout.trim() === tip) return;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    assert.fail("the push was not forwarded to the ssh:// mirror");
  });

  it("refuses an ssh:// remote without pinned host keys", async () => {
    const added = await api("remotes", {
      name: "bad",
      url: `${remote}/upstream`,
      key: register.key,
    });
    assert.equal(added.status, 400);
    assert.match(added.body, /host_keys/);
  });
});
