/**
 * `client/SshTransport` on Node: `SshClient` over a TCP socket.
 *
 * A remote's address is chosen by whoever registers it, so dialing is held to
 * the same outbound policy as HTTP (`Egress.node.ts`): public addresses only,
 * checked in the socket's own DNS lookup, unless the operator allows more.
 */
import { isIP } from "node:net";
import * as net from "node:net";
import { Readable, Writable } from "node:stream";

import type { SshSocket } from "@chr33s/ssh";
import { Layer } from "effect";

import { SshTransport } from "../client/Ssh.ts";
import { type AddressPolicy, checkedLookup, permitsAddress } from "./Egress.node.ts";
import * as SshClient from "./SshClient.ts";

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

export const make = (policy: AddressPolicy): SshTransport["Service"] =>
  SshClient.make((host, port) => dial(host, port, policy));

export const layer = (policy: AddressPolicy): Layer.Layer<SshTransport> =>
  Layer.succeed(SshTransport)(make(policy));
