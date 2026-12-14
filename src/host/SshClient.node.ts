/**
 * `client/SshTransport` on Node: `@chr33s/ssh` over a TCP socket. Each exec
 * logs in with the key it is handed and accepts only the host keys pinned
 * beside it; nothing is trusted on first sight.
 *
 * A remote's address is chosen by whoever registers it, so dialing is held to
 * the same outbound policy as HTTP (`Egress.node.ts`): public addresses only,
 * checked in the socket's own DNS lookup, unless the operator allows more.
 */
import { isIP } from "node:net";
import * as net from "node:net";
import { Readable, Writable } from "node:stream";

import { Client, type Identity, parsePrivateKey, type SshSocket } from "@chr33s/ssh";
import { Layer } from "effect";

import { SshTransport } from "../client/Ssh.ts";
import { type AddressPolicy, checkedLookup, permitsAddress } from "./Egress.node.ts";

const dial = (host: string, port: number, policy: AddressPolicy): Promise<SshSocket> =>
  new Promise((resolve, reject) => {
    if (isIP(host) !== 0 && !permitsAddress(policy, host)) {
      reject(new Error("outbound network policy denied the destination"));
      return;
    }
    const socket = net.connect({ host, port, lookup: checkedLookup(policy), timeout: 10_000 });
    socket.once("error", reject);
    socket.once("timeout", () => socket.destroy(new Error(`timed out connecting to ${host}`)));
    socket.once("connect", () => {
      socket.removeListener("error", reject);
      socket.setTimeout(0);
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

export const make = (policy: AddressPolicy): SshTransport["Service"] => {
  // Parsing a key derives it through WebCrypto; a remote's key is reused.
  const identities = new Map<string, Promise<Identity>>();
  const identityOf = (text: string) => {
    let parsed = identities.get(text);
    if (parsed === undefined) {
      parsed = parsePrivateKey(text);
      identities.set(text, parsed);
      parsed.catch(() => identities.delete(text));
    }
    return parsed;
  };
  return SshTransport.of({
    exec: async (target, command, env, credentials) => {
      const pinned = new Set(credentials.hostKeys);
      const client = await Client.connect(await dial(target.host, target.port, policy), {
        username: target.user ?? "git",
        identity: await identityOf(credentials.identity),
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
};

export const layer = (policy: AddressPolicy): Layer.Layer<SshTransport> =>
  Layer.succeed(SshTransport)(make(policy));
