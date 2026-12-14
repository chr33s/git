/**
 * `client/SshTransport` on Workers: `SshClient` over `cloudflare:sockets`.
 *
 * Workers cannot pin a checked DNS answer to a socket, so — as for HTTP in
 * `Egress.cloudflare.ts` — this is an allowlist of destinations whose DNS and
 * routing the operator trusts, and nothing is allowed by default.
 */
import { openTcp } from "@chr33s/ssh/cloudflare";
import { Config, Effect } from "effect";

import type { SshTransport } from "../client/Ssh.ts";
import { Invalid } from "../git/Error.ts";
import { commaList } from "../text.ts";
import * as SshClient from "./SshClient.ts";

const denied = () => new Error("outbound network policy denied the destination");

/** `host` or `host:port` (port 22 when absent), exact names only. */
export const destinations = (values: ReadonlyArray<string>): ReadonlySet<string> =>
  new Set(
    values.map((value) => {
      const match = /^([a-z0-9.-]+)(?::(\d{1,5}))?$/i.exec(value);
      const host = match?.[1]?.toLowerCase();
      const port = Number(match?.[2] ?? "22");
      if (
        host === undefined ||
        /^[\d.]+$/.test(host) ||
        host === "localhost" ||
        host.endsWith(".localhost") ||
        !Number.isInteger(port) ||
        port < 1 ||
        port > 65_535
      )
        throw denied();
      return `${host}:${port}`;
    }),
  );

export const configuration = Effect.fn("host.CloudflareSsh.configuration")(function* () {
  const raw = yield* Config.String("GIT_EGRESS_TRUSTED_SSH").pipe(Config.withDefault(""));
  return yield* Effect.try({
    try: () => destinations(commaList(raw)),
    catch: () =>
      new Invalid({
        field: "GIT_EGRESS_TRUSTED_SSH",
        reason: "expected comma-separated host or host:port names, without addresses or localhost",
      }),
  });
});

/** Dial only what `permits` allows; the deployed host passes `destinations`. */
export const make = (permits: (host: string, port: number) => boolean): SshTransport["Service"] =>
  SshClient.make(async (host, port) => {
    if (!permits(host.toLowerCase(), port)) throw denied();
    return openTcp(host, port, { timeoutMs: 10_000 });
  });

export const trusted = (allowed: ReadonlySet<string>) =>
  make((host, port) => allowed.has(`${host}:${port}`));
