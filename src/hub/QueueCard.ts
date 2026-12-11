/**
 * Failure cards: what a person or an agent needs to act on an eviction.
 *
 * Nothing here is stored. A `queue.left(failed)` carries the candidate and the
 * check that failed, and the pull request's own event DAG carries the check's
 * status, signer and `url` — which is where a CI provider puts the log. A card
 * is those joined where they are read (docs/queue.md §6.2), so the queue
 * namespace keeps carrying nothing anybody typed, and a card can never say
 * something the refs do not.
 *
 * Bounded by construction: every field is an identifier, an object id, a
 * status from a fixed list, a count, or a URL the check's signer recorded —
 * and the URL is cut at `MAX_URL` so one verbose provider cannot make a card
 * the size of a log.
 */
import { Effect } from "effect";

import { Repository } from "../git/Repository.ts";
import type { Oid } from "../git/Store.ts";
import type { PullRequest } from "./Projection.ts";
import type { Departure, Retry } from "./Queue.ts";

/** Longer than any URL a CI provider hands out, and far short of a log. */
export const MAX_URL = 512;

export interface Card {
  readonly pr: string;
  readonly reason: Departure["reason"];
  /** The check that failed, where one did. */
  readonly check: string | null;
  /** Its latest status against the candidate, where the fold holds one. */
  readonly status: "started" | "success" | "failure" | "neutral" | null;
  readonly candidate: Oid | null;
  /** What the candidate was merged onto: the step below it, or the branch. */
  readonly onto: Oid | null;
  readonly url: string | null;
  /** How many reruns were asked for against this candidate before it left. */
  readonly retries: number;
  /** Conflicting paths, where the pass that evicted it computed them. */
  readonly paths: ReadonlyArray<string>;
  /** What to run once the cause is fixed. */
  readonly retry: string;
}

/** The command that puts a fixed pull request back in the queue. */
export const reentry = (input: {
  readonly repo: string;
  readonly target: string;
  readonly pr: string;
}): string => `git+ queue enter --target ${input.target} ${input.repo} ${input.pr}`;

/**
 * One card, from what the refs say.
 *
 * `pullRequest` is the fold of the pull request that left, or `null` where
 * this replica could not read it — a card is still worth printing then, with
 * what the queue's own record says.
 */
export const card = Effect.fn("hub.QueueCard.card")(function* (input: {
  readonly repo: string;
  readonly target: string;
  readonly departure: Pick<Departure, "pr" | "reason" | "commit" | "check">;
  readonly pullRequest: PullRequest | null;
  readonly retries: ReadonlyArray<Retry>;
  readonly paths?: ReadonlyArray<string> | undefined;
}) {
  const repository = yield* Repository;
  const { departure } = input;
  const found =
    departure.commit === null || departure.check === null || input.pullRequest === null
      ? undefined
      : input.pullRequest.checks.find(
          (check) => check.name === departure.check && check.head === departure.commit,
        );
  const onto =
    departure.commit === null
      ? null
      : ((yield* repository.readCommit(departure.commit).pipe(
          Effect.map((info) => info.parents[0] ?? null),
          Effect.catchTags({
            ObjectNotFound: () => Effect.succeed(null),
            StorageFailure: () => Effect.succeed(null),
          }),
        )) ?? null);
  const url = found?.url ?? null;
  return {
    pr: departure.pr,
    reason: departure.reason,
    check: departure.check,
    status: found?.status ?? null,
    candidate: departure.commit,
    onto,
    url: url === null ? null : url.slice(0, MAX_URL),
    retries: input.retries.filter(
      (asked) => asked.pr === departure.pr && asked.commit === departure.commit,
    ).length,
    paths: input.paths ?? [],
    retry: reentry({ repo: input.repo, target: input.target, pr: departure.pr }),
  } satisfies Card;
});
