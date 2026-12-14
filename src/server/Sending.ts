/**
 * What a repository sends on, on its own, when a push lands.
 *
 * §25's standing instruction: a remote configured `push` or `mirror` gets the
 * refs this repository just accepted, without anybody asking. The trigger is
 * `post-receive` — the one hook that runs after the refs are durable, which is
 * exactly when there is something true to send.
 *
 * Its own module rather than part of `Replication.ts` for the reason
 * `Webhooks.ts` is separate: this is a *hook layer*, and a hook layer owns a
 * fork and an outbound request, while `Replication` is the pure half a caller
 * drives. Keeping them apart is what lets a test drive replication without a
 * scheduler and configure a scheduler without a network.
 *
 * Replication failure never rolls back the write that caused it. A push that
 * has been accepted is accepted: the refs are durable, the client has been
 * told so, and a remote that is down is the remote's problem. So this runs
 * detached and logs, exactly as delivery does.
 */
import { Cause, Clock, Effect, Exit, Layer } from "effect";

import { push, type PushRef } from "../client/Push.ts";
import { Hooks, type ReceiveResult, Repository } from "../git/Repository.ts";
import type { Credentials } from "../client/Ssh.ts";
import * as Auth from "./Auth.ts";
import * as Session from "../hub/Session.ts";
import * as Trace from "../hub/Trace.ts";
import * as Task from "../hub/Task.ts";
import { type Remote, Remotes, sends } from "./Remotes.ts";

/**
 * Which of a push's refs a remote's standing instruction covers.
 *
 * An empty pattern list is everything, which is what makes `{mode: "push"}`
 * mean what it looks like it means. A ref this push *deleted* is carried too:
 * a mirror that only ever adds is not a mirror, it is a graveyard.
 */
const matches = (pattern: string, ref: string): boolean =>
  pattern.endsWith("*") ? ref.startsWith(pattern.slice(0, -1)) : ref === pattern;

export const covered = (
  remote: Remote,
  results: ReadonlyArray<ReceiveResult>,
): ReadonlyArray<ReceiveResult> => {
  const patterns = remote.sync?.refs ?? [];
  return results.filter((result) => {
    if (!result.ok) return false;
    // Sessions, traces and tasks are never carried by a default. They hold the
    // prompts an agent was given, the repository bytes a harness showed a model
    // and the descriptions of work it was asked to do, which is the most
    // leak-prone thing this repository stores, and "everything" configured once
    // — a mirror, a backup, a fork — would put them somewhere nobody chose to
    // put them. Named explicitly they go, which is what a provenance remote is
    // (docs/agents.md §10, docs/context-pack.md §14).
    if (patterns.length === 0) {
      return (
        Session.sessionOf(result.ref) === null &&
        Trace.traceOf(result.ref) === null &&
        Task.taskOf(result.ref) === null
      );
    }
    return patterns.some((pattern) => matches(pattern, result.ref));
  });
};

/** A `push` call under construction: a credential is present or it is not. */
interface PushRequest {
  url: string;
  refs: ReadonlyArray<PushRef>;
  force: boolean;
  token?: string;
  ssh?: Credentials;
}

/** Send one push's worth of refs to one remote. */
const forward = Effect.fn("Sending.forward")(function* (
  remote: Remote,
  results: ReadonlyArray<ReceiveResult>,
) {
  const carried = covered(remote, results);
  if (carried.length === 0) return { accepted: 0, refused: 0 };

  // Sent as the *value* the push landed, not as the ref's name. A forward is
  // detached from the push that caused it, so by the time it runs a ref may
  // have moved again or been deleted — and `push` resolves a name at send
  // time and fails the whole call when one is gone, which dropped every other
  // ref in the batch on account of one. An oid cannot go stale that way: what
  // is forwarded is exactly what was accepted, and a later push forwards the
  // later value.
  // A delayed deletion must still name the value that was removed locally.
  // Otherwise it can delete a branch the mirror has since recreated or moved.
  const refs: PushRef[] = carried.map((result) =>
    result.to === null
      ? { local: result.ref, remote: result.ref, delete: true, expected: result.from }
      : { local: result.to, remote: result.ref },
  );

  // Never forced. A standing instruction is not a licence to overwrite what
  // the other side has: a ref that will not fast-forward there is a divergence
  // for a person, which is the same answer `reconcile` gives a branch.
  // Minted here rather than read out of the registry: a stored token expires
  // within a day against any hub-enabled destination, and this path fails into
  // a log, so it would go quiet without anybody being told.
  const request: PushRequest = { url: remote.url, refs, force: false };
  if (remote.url.startsWith("ssh://")) {
    // An `ssh://` remote logs in with its key; there is no token to mint.
    if (remote.key !== null) request.ssh = { identity: remote.key, hostKeys: remote.hostKeys };
  } else {
    const token = yield* Auth.present(remote);
    if (token !== undefined) request.token = token;
  }

  // The per-ref verdicts, not just the call. A receive-pack that answers at
  // all answers `ok`, and the refusals ride inside the response — so a mirror
  // rejecting every ref, on a stale credential or a ref it will not
  // fast-forward, was indistinguishable here from one keeping up. The
  // forwarding still cannot fail the push that caused it, so what this can do
  // about a refusal is name the remote and refs. Peer-supplied reason strings
  // and transport errors can contain credentials, so they stay out of logs.
  const outcomes = yield* push(request);
  const refused = outcomes.filter((result) => !result.ok);
  if (refused.length > 0) {
    yield* Effect.logWarning("replication refused; reconciliation required", {
      operation: "Sending.forward",
      remote: remote.name,
      refs: refused.map((result) => result.ref),
    });
  }
  return { accepted: outcomes.length - refused.length, refused: refused.length };
});

export interface SendingOptions {
  /** Swapped in tests for something that runs inline and can be awaited. */
  readonly background?: <A, E>(effect: Effect.Effect<A, E>) => Effect.Effect<void>;
}

/**
 * The forwarder itself, for a host that composes it with other hooks.
 *
 * Taken as values rather than from context because `Hooks` is one service: a
 * host that also delivers webhooks has to build both and combine them, and it
 * cannot do that by providing two layers.
 *
 * `using` supplies the repository to push *from*, and supplies it at
 * post-receive time rather than at layer-build time. Both halves of that
 * matter. The repository must be one built with **no hooks** — handed the one
 * this is installed on, a forward would be its own trigger — and it must not
 * be a dependency of the hook layer, because the hook layer is a dependency of
 * the repository: asking for one while building the other is a knot Effect
 * unties by giving somebody a second instance, and the webhook registry went
 * quiet on the side that lost.
 */
export const service = (input: {
  readonly remotes: Remotes["Service"];
  readonly using: <A, E>(effect: Effect.Effect<A, E, Repository>) => Effect.Effect<A, E>;
  readonly options?: SendingOptions;
}): Hooks["Service"] => {
  const { options, remotes: registry, using } = input;
  const background =
    options?.background ??
    (<A, E>(effect: Effect.Effect<A, E>) => Effect.forkDetach(effect).pipe(Effect.asVoid));

  return Hooks.of({
    preReceive: () => Effect.void,
    update: () => Effect.void,
    postReceive: Effect.fn("Sending.postReceive")(function* (
      results: ReadonlyArray<ReceiveResult>,
    ) {
      const queued = yield* Clock.currentTimeMillis;
      yield* background(
        Effect.gen(function* () {
          const configured = (yield* registry.list.pipe(
            Effect.catch(() =>
              Effect.logWarning("replication registry unavailable; reconciliation required", {
                operation: "Sending.list",
              }).pipe(Effect.as([])),
            ),
          )).filter(sends);
          yield* Effect.forEach(
            configured,
            (remote) =>
              Effect.gen(function* () {
                const started = yield* Clock.currentTimeMillis;
                const result = yield* forward(remote, results).pipe(Effect.exit);
                const failed = Exit.isFailure(result);
                const outcome = failed
                  ? Cause.hasInterruptsOnly(result.cause)
                    ? "cancelled"
                    : "failed"
                  : result.value.refused > 0
                    ? "refused"
                    : result.value.accepted > 0
                      ? "accepted"
                      : "skipped";
                const fields = {
                  component: "Sending",
                  operation: "Sending.forward",
                  event: "delivery_result",
                  outcome,
                  remote: remote.name,
                  queueMs: Math.max(0, started - queued),
                  durationMs: Math.max(0, (yield* Clock.currentTimeMillis) - started),
                };
                if (failed)
                  yield* Effect.logWarning("replication failed; reconciliation required", fields);
                else yield* Effect.logInfo("replication attempt finished", fields);
              }),
            { concurrency: 4, discard: true },
          );
        }).pipe(
          using,
          Effect.catchCause(() =>
            Effect.logWarning("replication failed; reconciliation required", {
              operation: "Sending.postReceive",
            }),
          ),
        ),
      );
    }),
  });
};

/**
 * The forwarder as a layer, for a caller with a repository already in hand.
 *
 * Not what a host installs — see `service` for why it cannot be — but exactly
 * what a test wants, where the repository being pushed from is the one under
 * test and there is no cycle to tie.
 */
export const hooks = (options?: SendingOptions): Layer.Layer<Hooks, never, Remotes | Repository> =>
  Layer.effect(
    Hooks,
    Effect.gen(function* () {
      const registry = yield* Remotes;
      const repository = yield* Repository;
      const using = <A, E>(effect: Effect.Effect<A, E, Repository>) =>
        effect.pipe(Effect.provideService(Repository, repository));
      if (options === undefined) return service({ remotes: registry, using });
      return service({ remotes: registry, using, options });
    }),
  );
