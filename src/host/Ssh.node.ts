/**
 * The Node host's SSH listener. One `SshServer` per TCP connection, so the key
 * a connection logged in with is known to its execs: `onAuth` is not told which
 * connection it is answering for.
 *
 * Any key that proves possession logs in. What it may do is each repository's
 * answer, asked per exec by `exec`, exactly as HTTP asks per request.
 */
import * as net from "node:net";
import { Readable, Writable } from "node:stream";

import { parsePrivateKey, SshServer } from "@chr33s/ssh";
import { Effect } from "effect";

import { type Fingerprint, fingerprintOf } from "../crypto/SshSignature.ts";
import * as Ssh from "../server/Ssh.ts";

export interface Exec {
  readonly exec: Ssh.Exec;
  /** The key this connection proved it holds. */
  readonly key: Fingerprint;
  readonly gitProtocol: string | undefined;
  readonly channel: Ssh.Channel;
}

export interface Listener {
  readonly port: number;
  readonly close: () => Promise<void>;
}

export const listen = async (options: {
  readonly port: number;
  readonly hostname: string;
  /** OpenSSH private key text. */
  readonly hostKey: string;
  /** Serves one exec; resolves to its exit status. */
  readonly exec: (input: Exec) => Promise<number>;
}): Promise<Listener> => {
  const hostKey = await parsePrivateKey(options.hostKey);
  const sockets = new Set<net.Socket>();

  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
    // A reset peer must not become an uncaught exception.
    socket.on("error", () => undefined);

    let key: Fingerprint | null = null;
    const ssh = new SshServer({
      hostKeys: [hostKey],
      authMethods: ["publickey"],
      onAuth: async (ctx) => {
        if (ctx.method !== "publickey") return { ok: false };
        // An unsigned probe asks whether the key is acceptable; any key is.
        if (!ctx.hasSignature) return { ok: true };
        if (!(await ctx.verify())) return { ok: false };
        key = await Effect.runPromise(fingerprintOf(ctx.blob));
        return { ok: true };
      },
      onSession: (session) => {
        session.onExec = async (command, channel) => {
          const exec = Ssh.parseExec(command);
          if (exec === null || key === null) {
            await channel.writeStderr(`not a git command: ${command.slice(0, 80)}\n`);
            await channel.exit(128);
            return;
          }
          const gitProtocol = session.env.get("GIT_PROTOCOL");
          const code = await options.exec({ exec, key, gitProtocol, channel }).catch(() => 1);
          await channel.exit(code);
        };
      },
    });

    // SAFETY: node's web streams and the global web stream types are the same
    // classes at runtime; only the lib declarations disagree.
    const readable = Readable.toWeb(socket) as ReadableStream<Uint8Array>;
    // SAFETY: as above.
    const writable = Writable.toWeb(socket) as WritableStream<Uint8Array>;
    const closed = new Promise<void>((resolve) => socket.once("close", () => resolve()));
    void ssh
      .handle({ readable, writable, closed, close: () => void socket.destroy() })
      .catch(() => undefined)
      .finally(() => socket.destroy());
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(options.port, options.hostname, () => {
      server.removeListener("error", reject);
      resolve();
    });
  });
  // SAFETY: a TCP listener's `address()` is an `AddressInfo` once listening.
  const { port } = server.address() as net.AddressInfo;

  return {
    port,
    close: () =>
      new Promise<void>((resolve, reject) => {
        server.close((error) => (error ? reject(error) : resolve()));
        for (const socket of sockets) socket.destroy();
      }),
  };
};
