/**
 * Infrastructure: the bucket and Durable Object are values in the program
 * that uses them, so each binding has one source of truth and its type is a
 * return type rather than codegen output. This is the only deploy path;
 * `wrangler.test.json` remains solely as the integration harness config.
 *
 * Deploying needs Cloudflare credentials (`alchemy login`), so CI checks
 * everything before the API call — see `alchemy.run.test.ts`.
 *
 *   alchemy dev · alchemy deploy --stage pr-123 · alchemy destroy
 */
import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import { Config, Effect, Option } from "effect";

import GitLive, { Git } from "./worker.ts";

export { Objects } from "./objects.ts";
export { Git, type GitBindings } from "./worker.ts";

export default Alchemy.Stack(
  "git",
  // Local state (`.alchemy/`), so planning and `alchemy dev` need no
  // Cloudflare account; deploys still authenticate through the provider.
  { providers: Cloudflare.providers(), state: Alchemy.localState() },
  Effect.gen(function* () {
    // Declaring the Worker provisions everything it hosts and binds: the DO
    // by contract, and the bucket the DO resolves `Objects` through.
    const worker = yield* Git;
    // SSH: a Spectrum application with this Worker as origin feeds its
    // `connect` handler. Declared only when a zone and a name are configured;
    // the Worker also needs the `GIT_SSH_HOST_KEY` secret. See docs/ssh.md.
    const zoneId = yield* Config.String("GIT_SSH_ZONE_ID").pipe(Config.option);
    const name = yield* Config.String("GIT_SSH_DNS_NAME").pipe(Config.option);
    if (Option.isSome(zoneId) && Option.isSome(name)) {
      yield* Cloudflare.Spectrum.Application("GitSsh", {
        zoneId: zoneId.value,
        dns: { type: "CNAME", name: name.value },
        protocol: "tcp/22",
        trafficType: "worker",
        originWorkerId: worker.workerId,
      });
    }
    return { url: worker.url };
  }).pipe(Effect.provide(GitLive)),
);
