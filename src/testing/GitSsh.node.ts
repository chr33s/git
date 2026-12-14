/**
 * The real `git upload-pack`/`receive-pack` behind an in-process SSH server,
 * for suites that check this project's SSH client against git itself. Any key
 * logs in; each exec runs the binary on `root` joined with the exec's path.
 */
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import * as net from "node:net";
import * as path from "node:path";
import { Readable, Writable } from "node:stream";

import { fingerprint, generateEd25519, SshServer } from "@chr33s/ssh";
import { Predicate } from "effect";

import * as Ssh from "../server/Ssh.ts";
import { gitEnv } from "./Git.ts";

export const realGit = async (root: string) => {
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
