/** The Node host's SSH listener: each TCP connection to `SshFront.handle`. */
import * as net from "node:net";
import { Readable, Writable } from "node:stream";

import { parsePrivateKey } from "@chr33s/ssh";

import * as SshFront from "./SshFront.ts";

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
  readonly exec: (input: SshFront.Exec) => Promise<number>;
}): Promise<Listener> => {
  const hostKey = await parsePrivateKey(options.hostKey);
  const sockets = new Set<net.Socket>();

  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
    // A reset peer must not become an uncaught exception.
    socket.on("error", () => undefined);

    // SAFETY: node's web streams and the global web stream types are the same
    // classes at runtime; only the lib declarations disagree.
    const readable = Readable.toWeb(socket) as ReadableStream<Uint8Array>;
    // SAFETY: as above.
    const writable = Writable.toWeb(socket) as WritableStream<Uint8Array>;
    const closed = new Promise<void>((resolve) => socket.once("close", () => resolve()));
    void SshFront.handle(
      { readable, writable, closed, close: () => void socket.destroy() },
      { hostKey, exec: options.exec },
    )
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
