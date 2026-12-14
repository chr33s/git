/**
 * `client/SshTransport` on Node: `@chr33s/ssh` over a TCP socket, a private
 * key to log in with, and host keys pinned by fingerprint. Nothing is trusted
 * on first sight: a host whose key is not pinned is refused.
 */
import * as net from "node:net";
import { Readable, Writable } from "node:stream";

import { Client, parsePrivateKey, type SshSocket } from "@chr33s/ssh";
import { Effect, Layer } from "effect";

import { SshTransport } from "../client/Ssh.ts";
import { Invalid } from "../git/Error.ts";

const dial = (host: string, port: number): Promise<SshSocket> =>
  new Promise((resolve, reject) => {
    const socket = net.connect(port, host);
    socket.once("error", reject);
    socket.once("connect", () => {
      socket.removeListener("error", reject);
      socket.on("error", () => undefined);
      resolve({
        // SAFETY: node's web streams and the global web stream types are the
        // same classes at runtime; only the lib declarations disagree.
        readable: Readable.toWeb(socket) as ReadableStream<Uint8Array>,
        // SAFETY: as above.
        writable: Writable.toWeb(socket) as WritableStream<Uint8Array>,
        closed: new Promise<void>((done) => socket.once("close", () => done())),
        close: () => void socket.destroy(),
      });
    });
  });

export const layer = (options: {
  /** OpenSSH private key text. */
  readonly identity: string;
  /** `SHA256:…` fingerprints of the host keys to accept, as `ssh-keygen -lf` prints them. */
  readonly hostKeys: ReadonlyArray<string>;
}): Layer.Layer<SshTransport, Invalid> =>
  Layer.effect(
    SshTransport,
    Effect.gen(function* () {
      const identity = yield* Effect.tryPromise({
        try: () => parsePrivateKey(options.identity),
        catch: () => new Invalid({ field: "identity", reason: "not an OpenSSH private key" }),
      });
      const pinned = new Set(options.hostKeys);
      return SshTransport.of({
        exec: async (target, command, env) => {
          const client = await Client.connect(await dial(target.host, target.port), {
            username: target.user ?? "git",
            identity,
            hostKey: (info) => pinned.has(info.fingerprint),
          });
          try {
            const stream = await client.execStream(command, { env: { ...env } });
            return {
              stdin: stream.stdin,
              stdout: stream.stdout,
              close: async () => {
                await stream.close().catch(() => undefined);
                await client.close();
              },
            };
          } catch (cause) {
            await client.close().catch(() => undefined);
            throw cause;
          }
        },
      });
    }),
  );
