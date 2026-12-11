/**
 * `git+ queue …` — landing several approved pull requests as one tested batch.
 *
 * The verbs below `run` are bookkeeping: they append the signed records that
 * let several agents cooperate on one branch (`hub/Queue.ts`). `run` is the
 * work, and its shape is `wake`'s: a pull-based pass that re-derives everything
 * from refs, so a hook can call it, and so can a timer, and so can a person. It
 * holds no lease and keeps no bookmark — a run that dies leaves the refs it had
 * already written and the next run continues from them.
 *
 * The one thing it never does is decide what may land. Every candidate it
 * builds is put to `Policy.evaluate` — the same judge a push meets — and landed
 * only if that says yes, under the compare-and-swap the judgement was made
 * against. So a runner is trusted with nothing: it proposes, and the boundary
 * disposes. That is also what makes two runners safe to have at once, and none
 * at all safe too.
 */
import { Console, DateTime, Duration, Effect } from "effect";
import { Argument, Command, Flag } from "effect/cli";

import {
  Invalid,
  NotLanded,
  type ObjectNotFound,
  type RequestLimitExceeded,
  type StorageFailure,
} from "../git/Error.ts";
import * as GitRepository from "../git/Repository.ts";
import { Repository } from "../git/Repository.ts";
import type { Oid } from "../git/Store.ts";
import * as PullRequest from "../hub/PullRequest.ts";
import * as Event from "../hub/Event.ts";
import * as HubProjection from "../hub/Projection.ts";
import * as Queue from "../hub/Queue.ts";
import * as QueueCard from "../hub/QueueCard.ts";
import { fingerprint, type PrivateKey } from "../crypto/SshSignature.ts";
import { permits } from "../trust/Certificate.ts";
import * as Policy from "../server/Policy.ts";
import { project as projectTrust } from "../trust/Projection.ts";
import * as Verify from "../trust/Verify.ts";
import { mustBeEnabled, readPrivateKey, repoArgument, rootFlag, withRepo } from "./shared.ts";

const identityOf = Effect.fn("queue.identityOf")(function* (repo: string) {
  return (yield* mustBeEnabled(repo)).genesis;
});

/**
 * A read failure as a value, so one entry's cannot end the pass.
 *
 * Everything this wraps is a fact about *this replica* — a projection it
 * cannot fold, an object it does not hold — and never about the entry itself.
 * Left to escape, one unfetched head blocked every other pull request in the
 * queue on every later run, with nothing in the output naming the cause. So
 * the caller gets the error back and says what it means for that entry; a
 * `_tag` in the result is what marks the read as failed.
 *
 * The three tags are named rather than caught wholesale: a failure this does
 * not know about is one nobody has decided the handling of, and swallowing it
 * here would turn it into a queue that silently declines to build.
 */
const settled = <A, R>(
  effect: Effect.Effect<A, Invalid | ObjectNotFound | RequestLimitExceeded | StorageFailure, R>,
): Effect.Effect<A | Invalid | ObjectNotFound | StorageFailure, RequestLimitExceeded, R> =>
  effect.pipe(
    Effect.catchTags({
      Invalid: (error) => Effect.succeed(error),
      ObjectNotFound: (error) => Effect.succeed(error),
      StorageFailure: (error) => Effect.succeed(error),
    }),
  );

const keyFlag = Flag.String("key").pipe(
  Flag.withDescription("Path to the SSH private key to sign with"),
);

const queueArgument = Argument.String("queue");

const ownerTtlFlag = Flag.Int("owner-ttl").pipe(
  Flag.withDefault(1800),
  Flag.withDescription(
    "Seconds a dependency that left may stay unfixed before what stacks on it is abandoned",
  ),
);

const retriesFlag = Flag.Int("retries").pipe(
  Flag.withDefault(0),
  Flag.withDescription("Reruns to ask CI for per candidate before a failed check evicts"),
);

/**
 * A target as somebody types it.
 *
 * `pr open --base main` takes a bare branch name and reads it as
 * `refs/heads/main`, and a sibling command that refused the same spelling
 * would be the only one here that did. The record itself still stores the full
 * name, because the protected-branch rules match on the ref being written and a
 * bare one matches nothing (`hub/Queue.ts`); this is where the two meet.
 */
const targetRef = (value: string): string => (value === "" ? value : Event.branchRef(value));

/**
 * Which queue a command is about.
 *
 * A queue is identified by what it is *for* far more often than by its id — an
 * agent woken by a push knows the branch, not the uuid — so `--target` is the
 * ordinary way in and the id is the exact one.
 */
const resolve = Effect.fn("queue.resolve")(function* (input: {
  readonly queue: string;
  readonly target: string;
  /**
   * What a queue that has ended is.
   *
   * A mistake for every verb that would append to it, and an ordinary state for
   * the one a timer fires: rotation is how a queue is meant to end, so a run
   * that exited non-zero on a closed one pinned the wake's bookmark against a
   * state the design makes inevitable.
   */
  readonly ended?: "refuse" | "report";
  /**
   * The fold, where the caller has already taken it.
   *
   * `close` asks whether the ref can be read at all before it asks anything
   * else, and the answer is the fold. Taken twice, the one command whose
   * purpose is to rescue a ref approaching the ceiling was the one that walked
   * it — and verified a signature per record — twice over.
   */
  readonly folded?: Queue.Projection | null;
}) {
  if (input.queue !== "") {
    const state = input.folded ?? (yield* Queue.project(input.queue));
    // A queue nobody opened is a queue nothing reads. Refused here because
    // appending anyway would *create* `refs/hub/queue/<typo>` — on a namespace
    // that cannot be deleted, holding records the projection ignores for ever,
    // and reported as success. A mistyped id must cost an error message rather
    // than a permanent entry in every ref listing this repository ever serves.
    if (!state.exists) {
      return yield* new Invalid({
        field: "queue",
        reason: `this repository holds no queue ${input.queue}; open one with \`git+ queue open\``,
      });
    }
    // And a queue that has ended reads nothing further. Refused for the same
    // reason a mistyped id is: an append here is a permanent record nothing
    // will ever act on — a pull request entered into it would simply never
    // land, and the command would have said it was entered. `run` asks for the
    // other reading, because a closed queue is what rotation leaves behind and
    // the verb a wake fires must report that rather than fail on it.
    if (state.closed !== null && input.ended !== "report") {
      return yield* new Invalid({
        field: "queue",
        reason: `${input.queue} was closed (${state.closed}); open a fresh queue for its branch`,
      });
    }
    // Both named and disagreeing is a caller that thinks it is talking about
    // one branch while this talks about another — a drifted hook appending
    // records to, or landing on, a branch its invocation never named. Refused
    // rather than resolved by precedence, because either precedence is silently
    // wrong for somebody.
    if (input.target !== "" && state.target !== targetRef(input.target)) {
      return yield* new Invalid({
        field: "target",
        reason: `${input.queue} serves ${state.target ?? "no branch"}, and --target names ${targetRef(input.target)}`,
      });
    }
    return state;
  }
  if (input.target === "") {
    return yield* new Invalid({
      field: "queue",
      reason: "name a queue with --queue <id> or the branch it serves with --target <ref>",
    });
  }
  const { found } = yield* Queue.forTarget(targetRef(input.target));
  if (found === null) {
    return yield* new Invalid({
      field: "target",
      reason: `this repository holds no queue for ${input.target}`,
    });
  }
  return found;
});

const open = Command.make(
  "open",
  {
    root: rootFlag,
    key: keyFlag,
    target: Flag.String("target").pipe(
      Flag.withDescription("The branch this queue lands on, as a full ref name"),
    ),
    repo: repoArgument,
  },
  ({ key, repo, root, target }) =>
    Effect.gen(function* () {
      const signer = yield* readPrivateKey(key);
      const queue = yield* withRepo(
        root,
        repo,
        Effect.gen(function* () {
          // One queue per target, refused here because it cannot be undone
          // there: `refs/hub/queue/*` is append-only, so a second queue for one
          // branch is a permanent split — `forTarget` picks the newer of them
          // on every replica, entries divide invisibly across the two, and two
          // runners delete each other's candidate branches.
          //
          // It catches the mistake and not the race: two `open` calls at once
          // both see nothing and both write. There is no compare-and-swap
          // across refs to have instead, and the same is true of a task claim
          // — saying so is better than implying a guarantee this cannot give.
          const existing = yield* Queue.forTarget(targetRef(target));
          if (existing.found !== null) {
            return yield* new Invalid({
              field: "target",
              reason: `${targetRef(target)} already has a queue: ${existing.found.queue}`,
            });
          }
          // A queue this replica cannot project could be for this branch, and
          // there is no way to find out from here. Said rather than refused:
          // `refs/hub/queue/*` cannot be deleted, so refusing would let one
          // unreadable queue — on any branch — block opening a queue for every
          // other branch, for good, which is a worse permanent state than the
          // one it guards against. And the duplicate it guards against is
          // largely inert: `forTarget` picks the newer of them on every
          // replica, so a second queue is a ref nobody consults unless they
          // name its id.
          if (existing.unreadable.length > 0) {
            yield* Console.error(
              `warning: ${existing.unreadable.join(", ")} cannot be read here, so this cannot tell whether one of them already serves ${targetRef(target)}`,
            );
          }
          const opened = yield* Queue.open({
            repo: (yield* identityOf(repo)).repoId,
            target: targetRef(target),
            key: signer,
          });
          return opened.queue;
        }),
      );
      // The id alone, so a hook can hand it to whatever it starts.
      yield* Console.log(queue);
    }),
);

const enter = Command.make(
  "enter",
  {
    root: rootFlag,
    key: keyFlag,
    queue: Flag.String("queue").pipe(Flag.withDefault("")),
    target: Flag.String("target").pipe(Flag.withDefault("")),
    after: Flag.String("after").pipe(
      Flag.atLeast(0),
      Flag.withDescription("A pull request this one must land after; repeat for several"),
    ),
    wait: Flag.Boolean("wait").pipe(
      Flag.withDefault(false),
      Flag.withDescription(
        "Return once the entry settles: exit 0 when merged, non-zero with its card otherwise",
      ),
    ),
    drive: Flag.Boolean("run").pipe(
      Flag.withDefault(false),
      Flag.withDescription("With --wait, run the queue's passes with this key between looks"),
    ),
    timeout: Flag.Int("timeout").pipe(
      Flag.withDefault(3600),
      Flag.withDescription("With --wait, seconds to wait before giving up (0: no limit)"),
    ),
    interval: Flag.Int("interval").pipe(
      Flag.withDefault(5),
      Flag.withDescription("With --wait, seconds between looks"),
    ),
    ownerTtl: ownerTtlFlag,
    retries: retriesFlag,
    repo: repoArgument,
    pr: Argument.String("pr"),
  },
  ({
    after,
    drive,
    interval,
    key,
    ownerTtl,
    pr,
    queue,
    repo,
    retries,
    root,
    target,
    timeout,
    wait,
  }) =>
    Effect.gen(function* () {
      const signer = yield* readPrivateKey(key);
      if (interval < 1 || timeout < 0 || ownerTtl < 0 || retries < 0) {
        return yield* new Invalid({
          field: "wait",
          reason:
            "--interval must be at least 1, and --timeout, --owner-ttl and --retries not negative",
        });
      }
      if (drive && !wait) {
        return yield* new Invalid({ field: "run", reason: "--run drives a wait; pass --wait too" });
      }
      const entered = yield* withRepo(
        root,
        repo,
        Effect.gen(function* () {
          const genesis = yield* identityOf(repo);
          const state = yield* resolve({ queue, target });
          const trust = yield* projectTrust(genesis);
          const pullRequest = yield* HubProjection.project(genesis, trust, pr);
          if (pullRequest.head === null || pullRequest.state !== "open") {
            return yield* new Invalid({
              field: "pr",
              reason: `${pr} is ${pullRequest.state} and proposes nothing to land`,
            });
          }
          if (state.target !== null && pullRequest.base !== state.target) {
            return yield* new Invalid({
              field: "pr",
              reason: `${pr} targets ${pullRequest.base}, and this queue lands on ${state.target}`,
            });
          }
          // Only what is a pull request in this repository, and never itself.
          // An `after` that names nothing is an entry that waits for ever.
          for (const dependency of after) {
            if (dependency === pr || !Event.isPullRequestId(dependency)) {
              return yield* new Invalid({
                field: "after",
                reason: `'${dependency}' cannot be stacked on; name another pull request`,
              });
            }
            const exists = yield* (yield* Repository).resolve(Event.refOf(dependency));
            if (exists === null) {
              return yield* new Invalid({
                field: "after",
                reason: `this repository holds no pull request ${dependency}`,
              });
            }
          }
          // Already here, at this revision: nothing to say. `Queue.project`
          // takes a re-entry as "this proposes something new now" and clears
          // the candidate built for it, so an append that changes nothing still
          // costs a rebuild — and where the entry was the chain's foot, a
          // `queue.reset` and the whole suffix with it. On the one hub ref that
          // cannot be shortened, a hook that re-enters what it already entered
          // is then a queue that grows toward its ceiling doing no work at all.
          const held = state.entries.find((entry) => entry.pr === pr);
          const sameStack =
            held !== undefined &&
            held.after.length === after.length &&
            held.after.every((dependency, at) => dependency === after[at]);
          if (held?.head === pullRequest.head && sameStack) {
            return { queue: state.queue, already: held.head };
          }
          yield* Queue.enter({
            repo: genesis.repoId,
            queue: state.queue,
            pr,
            head: pullRequest.head,
            key: signer,
            after,
          });
          return { queue: state.queue, already: "" };
        }),
      );
      const said =
        entered.already === "" ? `${pr} entered` : `${pr} is already queued at ${entered.already}`;
      // Under --wait stdout is the outcome, which something will parse; the
      // acknowledgement goes beside it rather than in front of it.
      if (!wait) return yield* Console.log(said);
      yield* Console.error(said);
      yield* waitFor({
        root,
        repo,
        pr,
        queue: entered.queue,
        key: signer,
        drive,
        timeoutSeconds: timeout,
        intervalSeconds: interval,
        ownerTtlSeconds: ownerTtl,
        retries,
      });
    }),
);

/**
 * Where an entry stands: still queued, landed, or gone with a card.
 *
 * Read fresh each look, from refs alone, so a waiter needs nothing a runner
 * holds — another member's pass, a wake rule or this process's own `--run`
 * all settle an entry the same way.
 */
const standing = Effect.fn("queue.standing")(function* (input: {
  readonly repo: string;
  readonly queue: string;
  readonly pr: string;
}) {
  const genesis = yield* identityOf(input.repo);
  const state = yield* Queue.project(input.queue);
  const trust = yield* projectTrust(genesis);
  const read = yield* settled(HubProjection.project(genesis, trust, input.pr));
  const pullRequest = "_tag" in read ? null : read;
  if (pullRequest?.state === "merged") {
    return { kind: "landed", mergeCommit: pullRequest.mergeCommit } as const;
  }
  if (state.entries.some((entry) => entry.pr === input.pr)) {
    return state.closed === null
      ? ({ kind: "queued" } as const)
      : ({ kind: "closed", reason: state.closed } as const);
  }
  const departed = state.left.findLast((held) => held.pr === input.pr);
  if (departed === undefined) return { kind: "queued" } as const;
  if (departed.reason === "landed") {
    return { kind: "landed", mergeCommit: pullRequest?.mergeCommit ?? null } as const;
  }
  const card = yield* QueueCard.card({
    repo: input.repo,
    target: state.target ?? "",
    departure: departed,
    pullRequest,
    retries: state.retries,
  });
  return { kind: "left", card } as const;
});

const waitFor = Effect.fn("queue.waitFor")(function* (input: {
  readonly root: string;
  readonly repo: string;
  readonly pr: string;
  readonly queue: string;
  readonly key: PrivateKey;
  readonly drive: boolean;
  readonly timeoutSeconds: number;
  readonly intervalSeconds: number;
  readonly ownerTtlSeconds: number;
  readonly retries: number;
}) {
  const started = DateTime.toEpochMillis(yield* DateTime.now);
  while (true) {
    // Each look and each pass its own repository scope: a pass announces what
    // it landed when its verb ends, and a wait that held one scope open for an
    // hour would hold every announcement with it.
    if (input.drive) {
      const outcome = yield* withRepo(
        input.root,
        input.repo,
        pass({
          repo: input.repo,
          queue: input.queue,
          target: "",
          key: input.key,
          dryRun: false,
          ownerTtlSeconds: input.ownerTtlSeconds,
          retries: input.retries,
        }),
      );
      yield* Console.error(JSON.stringify(outcome));
    }
    const now = yield* withRepo(
      input.root,
      input.repo,
      standing({ repo: input.repo, queue: input.queue, pr: input.pr }),
    );
    if (now.kind === "landed") {
      return yield* Console.log(
        JSON.stringify({ pr: input.pr, landed: true, mergeCommit: now.mergeCommit }, null, 2),
      );
    }
    if (now.kind === "left") {
      yield* Console.log(JSON.stringify(now.card, null, 2));
      return yield* new NotLanded({ pr: input.pr, reason: now.card.reason });
    }
    if (now.kind === "closed") {
      return yield* new NotLanded({ pr: input.pr, reason: `queue closed (${now.reason})` });
    }
    const elapsed = DateTime.toEpochMillis(yield* DateTime.now) - started;
    if (input.timeoutSeconds > 0 && elapsed >= input.timeoutSeconds * 1000) {
      return yield* new NotLanded({ pr: input.pr, reason: "timeout" });
    }
    yield* Effect.sleep(Duration.seconds(input.intervalSeconds));
  }
});

const leave = Command.make(
  "leave",
  {
    root: rootFlag,
    key: keyFlag,
    queue: Flag.String("queue").pipe(Flag.withDefault("")),
    target: Flag.String("target").pipe(Flag.withDefault("")),
    reason: Flag.String("reason").pipe(
      Flag.withDefault("withdrawn"),
      Flag.withDescription("landed | failed | conflict | stale | withdrawn"),
    ),
    repo: repoArgument,
    pr: Argument.String("pr"),
  },
  ({ key, pr, queue, reason, repo, root, target }) =>
    Effect.gen(function* () {
      const signer = yield* readPrivateKey(key);
      const known = ["landed", "failed", "conflict", "stale", "withdrawn"] as const;
      const chosen = known.find((entry) => entry === reason);
      if (chosen === undefined) {
        return yield* new Invalid({
          field: "reason",
          reason: `'${reason}' is not one of ${known.join(", ")}`,
        });
      }
      yield* withRepo(
        root,
        repo,
        Effect.gen(function* () {
          const genesis = yield* identityOf(repo);
          const state = yield* resolve({ queue, target });
          // Refused for the reason a mistyped queue id is: a record about
          // something that is not queued is one the projection ignores for
          // ever, on a ref nothing can shorten, reported as success.
          if (!state.entries.some((entry) => entry.pr === pr)) {
            return yield* new Invalid({
              field: "pr",
              reason: `${pr} is not in ${state.queue}`,
            });
          }
          yield* Queue.leave({
            repo: genesis.repoId,
            queue: state.queue,
            pr,
            reason: chosen,
            key: signer,
          });
          // And the branch it published goes with it. A pass only deletes the
          // branches of entries *it* settled, and no later pass can name this
          // one — so left here, the candidate commit is pinned out of reach of
          // collection for as long as the repository exists.
          //
          // Derived rather than read off the record: a `queue.reset` clears an
          // entry's candidate while the branch it published stays on disk, so
          // reading the name from the projection leaked exactly the ref this is
          // here to remove, in exactly the case a queue resets.
          if (state.target !== null) {
            const repository = yield* Repository;
            yield* repository.deleteRef(Queue.candidateBranch(state.target, pr));
          }
        }),
      );
      yield* Console.log(`${pr} left: ${reason}`);
    }),
);

const close = Command.make(
  "close",
  {
    root: rootFlag,
    key: keyFlag,
    queue: Flag.String("queue").pipe(Flag.withDefault("")),
    target: Flag.String("target").pipe(Flag.withDefault("")),
    reason: Flag.String("reason").pipe(
      Flag.withDefault("rotated"),
      Flag.withDescription("Why this queue is being ended"),
    ),
    repo: repoArgument,
  },
  ({ key, queue, reason, repo, root, target }) =>
    Effect.gen(function* () {
      const signer = yield* readPrivateKey(key);
      yield* withRepo(
        root,
        repo,
        Effect.gen(function* () {
          const genesis = yield* identityOf(repo);
          // Appending needs only the ref's head, not a walk, so this must still
          // close a queue whose fold no longer succeeds (a ref past the
          // ceiling) — only the branch sweep, which needs a full fold, is given
          // up in that case.
          //
          // Read as "can this ref be read?" rather than by catching whatever
          // `resolve` refused with, since every one of its refusals is an
          // `Invalid` — a catch would also rescue a *mistyped* id (creating
          // `refs/hub/queue/<typo>` on an undeletable namespace) or a
          // disagreeing `--target`, or a queue already closed. `StorageFailure`
          // is excluded deliberately: it is a property of this replica, not of
          // the history, and may succeed on retry, so a flaky read must not
          // permanently spend the queue and skip its branch sweep.
          //
          // The fold is kept and handed to `resolve` rather than redone: it is
          // the same probe, and folding twice would walk the ref and verify
          // every signature in it twice for one command.
          const folded =
            queue === ""
              ? null
              : yield* Queue.project(queue).pipe(
                  Effect.catchTags({
                    Invalid: () => Effect.succeed(null),
                    ObjectNotFound: () => Effect.succeed(null),
                  }),
                );
          if (queue !== "" && folded === null) {
            yield* Queue.close({ repo: genesis.repoId, queue, reason, key: signer });
            yield* Console.error(
              `warning: ${queue} could not be read here, so the branches it published were left; delete refs/heads/queue/<target>/* by hand`,
            );
            // The line every close prints is printed once, by the caller below.
            return;
          }
          const state = yield* resolve({ queue, target, folded });
          // Everything this queue ever held, not just what remains in it, gets
          // swept: an entry that left had its branch deleted by the pass that
          // settled it, but one removed by hand did not, and after the close
          // nothing can name it again.
          //
          // Swept before the record, so a failed close is retryable: every verb
          // refuses a closed queue, so a sweep interrupted after the record
          // would leave branches nothing could ever name again. Interrupted
          // before it, the queue is simply still open and a retry does the
          // whole job. Reversing the order is harmless the other way: a pass
          // writes its branch unconditionally, so one swept from a queue whose
          // close did not land comes back.
          //
          // A pass racing this close can still publish a branch after the
          // sweep, which nothing will then delete — the same race two `open`
          // calls have, with no compare-and-swap to prevent it; the residue is
          // one stray ref, not a wrong answer.
          if (state.target !== null) {
            const repository = yield* Repository;
            const everyone = new Set([
              ...state.entries.map((entry) => entry.pr),
              ...state.left.map((entry) => entry.pr),
            ]);
            for (const pr of everyone) {
              yield* repository.deleteRef(Queue.candidateBranch(state.target, pr));
            }
          }
          yield* Queue.close({
            repo: genesis.repoId,
            queue: state.queue,
            reason,
            key: signer,
          });
        }),
      );
      yield* Console.log(`closed: ${reason}`);
    }),
);

const list = Command.make("list", { root: rootFlag, repo: repoArgument }, ({ repo, root }) =>
  Effect.gen(function* () {
    const found = yield* withRepo(
      root,
      repo,
      Effect.gen(function* () {
        const queues: Array<Queue.Projection> = [];
        const unreadable: Array<{ readonly queue: string; readonly reason: string }> = [];
        for (const id of yield* Queue.queues()) {
          // One queue this replica cannot walk is one entry in this list it
          // cannot fill, and not a listing that fails. A history that arrived by
          // replication was never held to this host's ceiling, so failing would
          // let whoever grew one queue hide every other one. Reported rather
          // than skipped: a queue nothing lists and a queue that is not there
          // read identically otherwise.
          const state = yield* settled(Queue.project(id));
          if ("_tag" in state) unreadable.push({ queue: id, reason: state._tag });
          else queues.push(state);
        }
        return { queues, unreadable };
      }),
    );
    yield* Console.log(JSON.stringify(found, null, 2));
  }),
);

const show = Command.make(
  "show",
  { root: rootFlag, repo: repoArgument, queue: queueArgument },
  ({ queue, repo, root }) =>
    Effect.gen(function* () {
      const state = yield* withRepo(
        root,
        repo,
        Effect.gen(function* () {
          const folded = yield* Queue.project(queue);
          // A card for every failed departure, joined from the pull request's
          // own check event (docs/queue.md §6.2). Only where the pull request
          // can be read here; a card is a convenience, not the record.
          const cards: Array<QueueCard.Card> = [];
          const failed = folded.left.filter((held) => held.reason === "failed");
          if (failed.length > 0) {
            const genesis = yield* identityOf(repo);
            const trust = yield* projectTrust(genesis);
            for (const departure of failed) {
              const read = yield* settled(HubProjection.project(genesis, trust, departure.pr));
              cards.push(
                yield* QueueCard.card({
                  repo,
                  target: folded.target ?? "",
                  departure,
                  pullRequest: "_tag" in read ? null : read,
                  retries: folded.retries,
                }),
              );
            }
          }
          return { ...folded, cards };
        }),
      );
      yield* Console.log(JSON.stringify(state, null, 2));
    }),
);

/**
 * A candidate is a pure function of what it merges, its identity included.
 *
 * This matters more than it looks. A check is bound to an exact object id, so
 * if two passes over the same inputs produced two different candidate oids, a
 * check recorded against the first would never name the second — the queue
 * would rebuild, invalidate its own evidence, and never land anything. A wall
 * clock in the committer line is enough to cause that, which is why there is
 * not one here: the time is taken from the parents, and the identity is a
 * constant.
 *
 * It also makes two runners agree. Building the same batch, they produce the
 * same commit rather than two commits with the same content — so a candidate
 * one of them published and CI tested is the one the other lands.
 */
const CANDIDATE_AUTHOR = { name: "merge queue", email: "queue@chr33s-git" } as const;

const candidateSignature = Effect.fn("queue.candidateSignature")(function* (onto: Oid, head: Oid) {
  const repository = yield* Repository;
  let at = 0;
  for (const commit of [onto, head]) {
    const info = yield* repository.readCommit(commit);
    at = Math.max(at, info.committer.at.getTime());
  }
  return { ...CANDIDATE_AUTHOR, at: new Date(at), offset: 0 };
});

/**
 * Which commit carried a revision into the branch.
 *
 * Walked back along first parents from the tip, looking for the step whose
 * second parent is the revision — which is exactly the candidate a queue built
 * for it. The tip itself is the fallback and is true but coarse: it *contains*
 * the revision, and naming it for every entry of an interrupted batch
 * attributed all of them to the topmost step. Bounded by the same depth a chain
 * is, because that is how far back a queue's own landing can be.
 */
const carriedBy = Effect.fn("queue.carriedBy")(function* (head: Oid, tip: Oid, depth: number) {
  const repository = yield* Repository;
  let at = tip;
  for (let step = 0; step < depth; step++) {
    const info = yield* repository.readCommit(at).pipe(
      Effect.catchTags({
        ObjectNotFound: () => Effect.succeed(null),
        StorageFailure: () => Effect.succeed(null),
      }),
    );
    const [first, second] = info?.parents ?? [];
    if (info === null || first === undefined) break;
    if (second === head) return at;
    at = first;
  }
  return tip;
});

/**
 * Entries with each queued dependency ahead of what stacks on it.
 *
 * Otherwise entry order, which is the order a runner builds in (§4). Only
 * dependencies that are themselves queued move anything: one that is not is
 * either merged already or something to wait for, and neither has a place in
 * this pass's order. A cycle is reported rather than broken by guessing — each
 * entry in it stacks on something that stacks on it, so none of them can be
 * built beneath the others.
 */
export interface StackOrder {
  readonly ordered: ReadonlyArray<Queue.Entry>;
  readonly cyclic: ReadonlySet<string>;
}

export const stackOrder = (entries: ReadonlyArray<Queue.Entry>): StackOrder => {
  const queued = new Map(entries.map((entry) => [entry.pr, entry]));
  const ordered: Array<Queue.Entry> = [];
  const placed = new Set<string>();
  const visiting = new Set<string>();
  const cyclic = new Set<string>();
  const visit = (entry: Queue.Entry): void => {
    if (placed.has(entry.pr)) return;
    if (visiting.has(entry.pr)) {
      cyclic.add(entry.pr);
      return;
    }
    visiting.add(entry.pr);
    for (const dependency of entry.after) {
      const held = queued.get(dependency);
      if (held !== undefined) visit(held);
      if (cyclic.has(dependency)) cyclic.add(entry.pr);
    }
    visiting.delete(entry.pr);
    placed.add(entry.pr);
    ordered.push(entry);
  };
  for (const entry of entries) visit(entry);
  return { ordered, cyclic };
};

/**
 * Which step of a chain under `queueChecks: "tip"` to ask CI about next.
 *
 * `statuses` is the chain above what landed, bottom first. The lowest red step
 * bounds the search from above and the highest green step under it from below
 * (the branch itself, `-1`, is green by definition). Adjacent, the red one is
 * the cause; apart, the midpoint is the next question. With no red step the
 * top is what needs a run. docs/queue.md §6.1.
 */
export const bisect = (
  statuses: ReadonlyArray<"green" | "red" | "pending">,
):
  | { readonly kind: "none" }
  | { readonly kind: "probe"; readonly at: number }
  | { readonly kind: "culprit"; readonly at: number } => {
  const red = statuses.indexOf("red");
  if (red < 0) {
    return statuses.length === 0 || statuses.at(-1) === "green"
      ? { kind: "none" }
      : { kind: "probe", at: statuses.length - 1 };
  }
  let green = -1;
  for (let at = 0; at < red; at++) if (statuses[at] === "green") green = at;
  return red === green + 1
    ? { kind: "culprit", at: red }
    : { kind: "probe", at: Math.floor((green + red) / 2) };
};

/** What one pass did, reported rather than narrated. */
interface Pass {
  readonly queue: string;
  readonly target: string;
  /** What the branch held when the pass started. */
  readonly from: Oid | null;
  /** What it holds now — the same value where nothing landed. */
  readonly to: Oid | null;
  readonly landed: ReadonlyArray<string>;
  /**
   * What a dry run would have landed, and nothing on a pass that landed it.
   *
   * Kept out of `landed` deliberately: a hook gating on that field would read
   * an untouched branch as a merged one, and `dryRun: true` sitting beside it
   * is not something a shell one-liner is going to check.
   */
  readonly wouldLand: ReadonlyArray<string>;
  readonly built: ReadonlyArray<{ readonly pr: string; readonly commit: Oid }>;
  readonly dropped: ReadonlyArray<{ readonly pr: string; readonly reason: string }>;
  /**
   * What a dry run would have taken out of the queue, and nothing on a pass
   * that took them out; see `wouldLand` for why the two are not one field.
   */
  readonly wouldDrop: ReadonlyArray<{ readonly pr: string; readonly reason: string }>;
  /**
   * Entries this runner could not build, and why.
   *
   * Distinct from `dropped`, and deliberately: what these say is that *this
   * replica* could not read something, which is a fact about the runner rather
   * than about the entry. Recording a `queue.left` for one would put a claim
   * about somebody else's work on an append-only ref on the strength of a local
   * object being missing, so nothing is written — the entry stays queued and
   * another runner, or this one after a fetch, builds it.
   */
  readonly unbuilt: ReadonlyArray<{ readonly pr: string; readonly reason: string }>;
  /** Still queued and waiting on something — usually a check that has not run. */
  readonly waiting: ReadonlyArray<string>;
  /**
   * Why the chain did not land, where it did not.
   *
   * The boundary's own words. Without them a pass that refused every candidate
   * reported `landed: []` and nothing else, which reads exactly like a pass
   * with nothing to do — and the two need very different responses.
   */
  readonly refused: ReadonlyArray<{ readonly pr: string; readonly reason: string }>;
  readonly reset: boolean;
  /** Whether a dry run *would* have reset; `false` on a pass that did. */
  readonly wouldReset: boolean;
  /**
   * A card for every entry this pass took out, or would have, other than by
   * landing: what failed, against which candidate, where its log is, and what
   * to run once it is fixed (docs/queue.md §6.2).
   */
  readonly cards: ReadonlyArray<QueueCard.Card>;
  /**
   * The entries whose candidate branches are published for CI to run. Every
   * waiting step under `queueChecks: "each"`; under `"tip"`, the one step the
   * search is asking about (§6.1).
   */
  readonly probes: ReadonlyArray<string>;
  /** Reruns asked for, and the ones a dry run would have asked for (§6.4). */
  readonly retried: ReadonlyArray<{ readonly pr: string; readonly check: string }>;
  readonly wouldRetry: ReadonlyArray<{ readonly pr: string; readonly check: string }>;
  /**
   * Whether this pass wrote anything a reader can see.
   *
   * A dry run moves no ref and records no event, which is what makes it safe.
   * It does still *write objects* — a candidate has to be built to be reported,
   * and building one writes its trees and its commit — but they are content
   * addressed and reachable from nothing, so they cost a `gc` and change no
   * answer. `git merge-tree` writes a tree for the same reason.
   */
  readonly dryRun: boolean;
}

/**
 * One pass of the queue: rebuild the chain, land what the boundary allows.
 *
 * Everything is re-derived from refs, so this is safe to run twice, safe to
 * interrupt, and safe to run beside another copy of itself. Nothing here is a
 * lock and nothing here is a bookmark.
 */
const pass = Effect.fn("queue.pass")(function* (input: {
  readonly repo: string;
  readonly queue: string;
  readonly target: string;
  readonly key: PrivateKey;
  readonly dryRun: boolean;
  /** How long a dependency that left may stay unfixed before its stack is abandoned. */
  readonly ownerTtlSeconds: number;
  /** How many reruns to ask for per candidate before a failed check evicts. */
  readonly retries: number;
}) {
  const repository = yield* Repository;
  const genesis = yield* identityOf(input.repo);

  // A run with nothing to do *succeeds*. This is the verb a wake fires on a
  // schedule, and a wake holds its bookmark when what it started failed — so a
  // pass that exited non-zero on an ordinary state (a branch between queues, a
  // rule not turned on) made every later wake replay the whole ref from the
  // stale bookmark and re-run every other rule on it, for ever. The states
  // below are all "this branch is not queueing right now", which is a report
  // and not a failure; a caller naming a queue that does not exist is a mistake
  // and still one, which is why `--queue` goes through `resolve` and `--target`
  // does not.
  let named = input.queue;
  const skip = (why: string) => ({ skipped: why, queue: named, dryRun: input.dryRun });

  // Naming neither is a caller mistake, not a state — and one a hook makes by
  // expanding an argument to nothing, which is exactly when a silent success
  // stops it queueing for good. Refused as the other verbs refuse it.
  if (input.queue === "" && input.target === "") {
    return yield* new Invalid({
      field: "queue",
      reason: "name a queue with --queue <id> or the branch it serves with --target <ref>",
    });
  }

  const byTarget = input.queue === "" ? yield* Queue.forTarget(targetRef(input.target)) : null;
  const found =
    byTarget === null
      ? yield* resolve({ queue: input.queue, target: input.target, ended: "report" })
      : byTarget.found;
  if (found === null) {
    // "None here" and "I could not read one" are different answers, and this
    // is the verb a timer fires unattended — where the second one silently
    // reading as the first is a queue that has stopped running with nothing
    // saying so. `open` warns and `list` reports in the same situation.
    const blind = byTarget?.unreadable ?? [];
    return skip(
      blind.length === 0
        ? `this repository holds no open queue for ${targetRef(input.target)}`
        : `this repository holds no open queue for ${targetRef(input.target)}, and ${blind.join(", ")} cannot be read here`,
    );
  }
  const state = found;
  named = state.queue;
  // Rotation's own leavings, and a report rather than a failure. `--target`
  // never arrives here closed — `forTarget` hides one — but `--queue` names an
  // exact ref, and a wake rule written against an id outlives the queue it
  // named. Failing there pinned the bookmark on that ref for good, replaying
  // every other rule on it at every wake, which is the failure this verb's
  // whole "nothing to do succeeds" rule exists to prevent.
  if (state.closed !== null) {
    return skip(`${state.queue} was closed (${state.closed}); open a fresh queue for its branch`);
  }
  if (state.target === null) return skip(`${state.queue} names no target branch`);
  const target = state.target;
  const rules = yield* Policy.rulesOf();

  // Said long before it is fatal. A queue ref grows for as long as its branch
  // does, and past the ceiling a fold will walk it is unreadable and — being
  // append-only — unremovable, taking `queue run` on that branch with it. This
  // is the one hub ref that can reach that bound just by doing its job, so the
  // warning is the difference between rotating a queue and losing one.
  const ceiling = yield* Event.ceilingOf();
  if (state.records * 4 > ceiling * 3) {
    yield* Console.error(
      `warning: ${state.queue} holds ${String(state.records)} of ${String(ceiling)} records; close it and open a fresh queue for ${target ?? "this branch"} before it passes the ceiling`,
    );
  }

  // A candidate is a commit this runner makes, and `requireProvenance` is a
  // rule about *every* commit a push introduces — so a candidate would have to
  // carry a `Session:` trailer naming a session that says it produced it. It
  // does not, and cannot yet: a session id is chosen when the session opens,
  // and a candidate's object id has to be a pure function of what it merges
  // (see `candidateSignature`), so an id that varied per pass would move the
  // candidate out from under the checks recorded against it — which is the one
  // failure that makes a queue unable to land anything at all.
  //
  // Refused here rather than left to the boundary, which would refuse each
  // candidate individually and correctly. The difference is what a pass costs
  // while the combination stands: building, publishing and recording a
  // `queue.candidate` every wake, for ever, on a ref that only grows. Said once
  // is better than churned indefinitely.
  if (rules.requireProvenance) {
    return skip(
      `${target} requires provenance, and a queue candidate carries none: ` +
        "the two cannot be used together yet (docs/queue.md). Turn off " +
        "requireProvenance for this repository, or land pull requests directly.",
    );
  }

  // And a protected branch that does not admit candidates will refuse every one
  // this could build. Refused here for the reason above: left to the boundary,
  // each pass would publish a candidate branch and append a `queue.candidate`
  // record that can never land — and because a candidate is a pure function of
  // what it merges, every direct push that moves the branch makes a new one, so
  // the churn is unbounded on a ref that only grows. `queueCandidates` is off by
  // default, which makes this the shape a queue is most likely to be run in
  // before somebody turns the rule on.
  if (Policy.isProtected(rules, target) && Policy.needsReview(rules) && !rules.queueCandidates) {
    return skip(
      `${target} is protected and does not admit queue candidates; ` +
        "set queueCandidates in the branch rules to let it take them",
    );
  }

  // A direct ref's value is both the build base and the write expectation.
  // Reading the base first and its expectation later can attach a concurrent
  // writer's newer value to a candidate that was built from the older one.
  // A symbolic ref has no raw oid, so only that case needs resolution; its
  // expectation remains the raw null the store compares against.
  const held = yield* repository.readRef(target);
  const from = held ?? (yield* repository.resolve(target));

  const trust = yield* projectTrust(genesis);
  const print = yield* fingerprint(input.key.publicKey);
  const member = trust.members.get(print) ?? null;
  const principal: Policy.Principal = {
    member,
    capabilities: member?.capabilities ?? [],
  };

  // The staleness bound every other door applies. `Policy.evaluate` judges one
  // ref update against the rules; the bound on how old a membership view may be
  // lives in `gate` and `gateWrite`, because it is about the *request* rather
  // than about the update. A runner that judged itself with `evaluate` alone
  // was the one writer exempt from it — landing batch after batch on a branch
  // whose every `git push` was being refused for exactly that reason.
  // Landing writes `pr.merged`, which the fold counts only from a key holding
  // `hub.merge`. The ref charge for `refs/hub/pr/*` is the `hub.` prefix alone,
  // so a runner without it had its record accepted onto the ref and then
  // silently dropped by the fold — leaving every pull request it landed open on
  // every replica, for ever. Said before anything moves, and as a report rather
  // than a failure: it is a mis-provisioned key, and a wake must not spin on it.
  if (!permits(principal.capabilities, "hub.merge")) {
    return skip("this key cannot record a merge: landing appends pr.merged, which needs hub.merge");
  }

  // And the same reading of the queue's own records. Every pass appends to
  // `refs/hub/queue/*`, whose charge is `hub.queue` exactly rather than the
  // `hub.` prefix the other namespaces take, so a runner without it writes a
  // coordination record every replica refuses on push: what it built, what it
  // dropped and what it reset stay on this copy alone, and the next runner
  // elsewhere rebuilds from a queue that never learned any of it.
  if (!permits(principal.capabilities, "hub.queue")) {
    return skip(
      "this key cannot record a pass: building and settling append to refs/hub/queue/*, which needs hub.queue",
    );
  }

  if (rules.maxTrustAgeSeconds > 0) {
    const stale = Verify.fresh(trust, rules.maxTrustAgeSeconds * 1000);
    if (!stale.ok) return skip(stale.reason);
  }

  const dropped: Array<{ readonly pr: string; readonly reason: string }> = [];
  /** What a dry run would have taken out of the queue; empty on a real pass. */
  const wouldDrop: Array<{ readonly pr: string; readonly reason: string }> = [];
  const unbuilt: Array<{ readonly pr: string; readonly reason: string }> = [];
  const refused: Array<{ readonly pr: string; readonly reason: string }> = [];
  const built: Array<{ readonly pr: string; readonly commit: Oid }> = [];
  const settledEntries = new Set<string>();
  const observedEntries = new Map(state.entries.map((entry) => [entry.pr, entry]));
  const record = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    input.dryRun ? Effect.void : Effect.asVoid(effect);

  const leaveObserved = Effect.fn("queue.leaveObserved")(function* (
    pr: string,
    reason: Queue.QueueLeft["reason"],
    failure?: { readonly commit: Oid; readonly check: string },
  ) {
    const entry = observedEntries.get(pr);
    if (entry === undefined) return false;
    const commit = yield* Queue.leave({
      repo: genesis.repoId,
      queue: state.queue,
      pr,
      reason,
      key: input.key,
      entered: entry.entered,
      failure,
    });
    if (commit === null) return false;
    settledEntries.add(pr);
    return true;
  });

  const mergeObserved = Effect.fn("queue.mergeObserved")(
    function* (pr: string, head: Oid, mergeCommit: Oid) {
      const expected = yield* repository.readRef(Event.refOf(pr));
      const current = yield* HubProjection.project(genesis, trust, pr);
      if (current.head !== head || current.state !== "open") return false;
      yield* PullRequest.merged({
        repo: genesis.repoId,
        pr,
        head,
        mergeCommit,
        key: input.key,
        expected,
      });
      return true;
    },
    Effect.retry({ times: 3, while: (error) => error._tag === "RefConflict" }),
  );

  // A dry run records nothing, so nothing was dropped — said separately for the
  // reason `wouldLand` is said separately from `landed`: a caller gating on
  // `dropped` would otherwise read a rehearsal as an eviction that happened.
  //
  // Every departure other than landing comes with a card, assembled from what
  // the refs already say: the departure's own fields, the pull request's check
  // event, and — for a conflict — the paths this pass computed and the ref
  // deliberately does not carry.
  const cards: Array<QueueCard.Card> = [];
  /** What each entry this pass settled, or would have, left as. */
  const outcomes = new Map<string, Queue.QueueLeft["reason"]>();
  const drop = (
    pr: string,
    reason: Queue.QueueLeft["reason"],
    extra: {
      readonly failure?: { readonly commit: Oid; readonly check: string };
      readonly paths?: ReadonlyArray<string>;
      readonly pullRequest?: HubProjection.PullRequest;
    } = {},
  ) =>
    Effect.gen(function* () {
      if (input.dryRun) wouldDrop.push({ pr, reason });
      else if (yield* leaveObserved(pr, reason, extra.failure)) dropped.push({ pr, reason });
      else return;
      outcomes.set(pr, reason);
      if (reason === "landed") return;
      cards.push(
        yield* QueueCard.card({
          repo: input.repo,
          target,
          departure: {
            pr,
            reason,
            commit: extra.failure?.commit ?? null,
            check: extra.failure?.check ?? null,
          },
          pullRequest: extra.pullRequest ?? null,
          retries: state.retries,
          paths: extra.paths,
        }),
      );
    });

  // A queue with nothing under it is a queue with nothing to do, and a branch
  // that does not exist is one no candidate can be merged onto.
  if (from === null) {
    return {
      queue: state.queue,
      target,
      from,
      to: from,
      landed: [],
      wouldLand: [],
      built,
      dropped,
      wouldDrop,
      unbuilt,
      waiting: state.entries.map((entry) => entry.pr),
      refused: [{ pr: "", reason: `${target} does not exist, so nothing can be merged onto it` }],
      reset: false,
      wouldReset: false,
      cards,
      probes: [],
      retried: [],
      wouldRetry: [],
      dryRun: input.dryRun,
    } satisfies Pass;
  }

  // The chain on record was not built on what the branch now holds, so the
  // candidates in it are stale. Recorded before rebuilding, so a reader can
  // tell a rebuild from a first build.
  //
  // Established positively — *no* recorded candidate sits directly on the
  // branch tip — rather than by picking one entry and asking where it was
  // built. A chain's foot is the only step built on the tip, and finding it by
  // taking the first entry that has a candidate is wrong the moment an entry
  // re-enters: its candidate is cleared in place, so the search returns a
  // later step whose `onto` is another candidate, and the pass then recorded a
  // reset that had not happened on a ref nothing can shorten.
  /**
   * The hub refs this pass may append to, and where they stood before it did.
   *
   * `pr.merged` and `queue.leave` append through `Event.appendTo` — a bare
   * `setRef` that tells no mirror — unlike landing, which goes through
   * `receive`; forwarding one without the other is worse than neither, since a
   * mirror would take the code and keep showing its pull requests as open
   * forever.
   *
   * Read here rather than derived from what the pass writes, since those
   * writes are scattered across every branch of it (drop, reset, candidate,
   * landing) and a list assembled per site would miss whatever the next branch
   * added. Read above the reset below for the same reason: a pass whose only
   * hub write is that reset must still announce it, and one that wrote more
   * must announce a `from` already behind the reset, or a subscriber walking
   * the range would skip past the record saying its chain is stale.
   *
   * Candidate branches are included too: a `queue.candidate` record names the
   * branch it published, so a receiver taking the record without the ref holds
   * a name it cannot resolve, and a mirror-fetching CI finds nothing there. A
   * branch this pass deletes is announced as a deletion, since that is what a
   * settled entry is on both sides.
   */
  const hubRefs = [
    Queue.refOf(state.queue),
    ...state.entries.flatMap((entry) => [
      Event.refOf(entry.pr),
      Queue.candidateBranch(target, entry.pr),
    ]),
  ];
  const hubBefore = new Map<string, Oid | null>();
  for (const ref of hubRefs) hubBefore.set(ref, yield* repository.resolve(ref));
  const candidateTips = new Map(hubBefore);

  const recorded = state.entries.flatMap((entry) =>
    entry.candidate === null ? [] : [entry.candidate],
  );
  let reset = recorded.length > 0 && !recorded.some((candidate) => candidate.onto === from);
  if (reset) {
    yield* record(
      Queue.reset({ repo: genesis.repoId, queue: state.queue, at: from, key: input.key }),
    );
  }

  /**
   * The branch a candidate is published on; ordinary, deletable, collectable.
   *
   * Named for the pull request rather than for its place in the chain. A
   * position moves when an entry ahead of it is skipped, so a positional name
   * force-moved one pull request's published branch to another's candidate
   * while the `queue.candidate` record for the first still named it — a branch
   * CI had been told to fetch, now holding somebody else's work.
   */
  const branchOf = (pr: string) => Queue.candidateBranch(target, pr);

  const chain: Array<{
    readonly pr: string;
    readonly commit: Oid;
    readonly head: Oid;
    readonly branch: string;
    readonly checks: ReadonlyArray<HubProjection.Check>;
    readonly pullRequest: HubProjection.PullRequest;
  }> = [];
  const tipChecks = rules.queueChecks === "tip";

  // Stacks: dependencies first, and what to make of a dependency that is not
  // in this pass's chain (docs/queue.md §6.3).
  const { ordered, cyclic } = stackOrder(state.entries);
  const now = DateTime.toEpochMillis(yield* DateTime.now);
  const dependencyFolds = new Map<string, HubProjection.PullRequest | null>();
  const stackedOn = Effect.fn("queue.stackedOn")(function* (entry: Queue.Entry) {
    for (const dependency of entry.after) {
      if (chain.some((step) => step.pr === dependency)) continue;
      const outcome = outcomes.get(dependency);
      if (outcome === "landed") continue;
      if (outcome === undefined && observedEntries.has(dependency)) {
        return {
          abandoned: false,
          reason: `waits for ${dependency}, which is queued and not built yet`,
        };
      }
      let folded = dependencyFolds.get(dependency);
      if (folded === undefined) {
        const read = yield* settled(HubProjection.project(genesis, trust, dependency));
        folded = "_tag" in read ? null : read;
        dependencyFolds.set(dependency, folded);
      }
      if (folded?.state === "merged") continue;
      if (outcome !== undefined) {
        return {
          abandoned: false,
          reason: `waits for ${dependency}, which left this pass (${outcome}); its author has ${String(input.ownerTtlSeconds)}s to fix it`,
        };
      }
      const departed = state.left.findLast((held) => held.pr === dependency);
      if (departed === undefined || departed.reason === "landed") {
        return { abandoned: false, reason: `waits for ${dependency}, which is not queued` };
      }
      const deadline = Date.parse(departed.at) + input.ownerTtlSeconds * 1000;
      if (Number.isNaN(deadline) || now > deadline) {
        return {
          abandoned: true,
          reason: `${dependency} left (${departed.reason}) and was not back within ${String(input.ownerTtlSeconds)}s`,
        };
      }
      return {
        abandoned: false,
        reason: `waits for ${dependency}, which left (${departed.reason}); its author has until ${new Date(deadline).toISOString()}`,
      };
    }
    return null;
  });
  let tip = from;
  let position = 0;

  /**
   * What the branch already holds, walked once for the whole pass.
   *
   * Every entry asks whether its revision is in the branch, and asked one at a
   * time that is a full history walk apiece — the walk is the entire cost and
   * none of it depends on which revision is being asked about. Settling entries
   * past the build depth made that a walk per *entry* rather than per built
   * step, so the queue's own length set how much history a pass re-read; one
   * walk and a lookup each is the same answer for the price of the longest one.
   *
   * `null` where the store could not answer, which is a fact about this replica
   * and settles nothing: every entry reports it and stays queued.
   */
  const reached =
    state.entries.length === 0
      ? new Set<Oid>()
      : yield* repository
          .ancestry([from])
          .pipe(Effect.catchTag("StorageFailure", () => Effect.succeed(null)));

  for (const entry of ordered) {
    // Every way a read can fail, not only `Invalid` — the same rule the merge
    // below follows, and for the same reason: a fold this replica cannot
    // complete says nothing about the entry, and letting it escape aborted the
    // whole pass.
    const pullRequest = yield* settled(HubProjection.project(genesis, trust, entry.pr));
    if ("_tag" in pullRequest) {
      unbuilt.push({ pr: entry.pr, reason: `could not be read here: ${pullRequest._tag}` });
      continue;
    }

    // Aimed somewhere else: settled, and a permanent `queue.left` is what says
    // so. Separated from the read failure above deliberately — that says what
    // this replica could not do, and this says what the pull request did.
    if (pullRequest.base !== target) {
      yield* drop(entry.pr, "stale");
      continue;
    }

    // Closed without merging: settled, whatever its head has done since. Asked
    // before the head check because a pull request that closed *after* its head
    // moved was otherwise never settled at all — the moved-head branch below
    // returns first, so no `queue.left` was ever written, the entry stayed in
    // the projection, its candidate branch stayed on disk, and `queue enter`
    // refuses a closed pull request so it could never be re-entered either.
    if (pullRequest.state === "closed") {
      yield* drop(entry.pr, "stale");
      continue;
    }

    // A moved head is a different thing, and recording it as settled made the
    // projection's own re-entry rule unreachable: `Queue.project` updates an
    // entry's head *in place*, keeping the position it already had, which is
    // exactly what somebody who pushed a fix to a queued pull request should
    // get — but only if the entry is still there when they re-enter. Dropping
    // it the moment a pass noticed the push sent them to the back instead, and
    // the faster the wake, the more certain that was.
    // Open only. A merged pull request whose head has moved on is not waiting
    // to be re-entered — it is finished, and the check below settles it.
    if (pullRequest.state === "open" && pullRequest.head !== entry.head) {
      unbuilt.push({
        pr: entry.pr,
        reason: `proposes ${pullRequest.head} now and was entered at ${entry.head}; enter it again`,
      });
      continue;
    }

    // Already in the branch, whatever put it there. A pass that landed a batch
    // and died before recording it left its entries queued, and the next pass
    // then built a no-op merge for each — a candidate whose tree is the tip's
    // own, which no check names and which therefore never lands, stalling the
    // whole queue behind work that was already done. Settling it here is the
    // recovery path, and it costs a lookup in the walk taken above.
    //
    // Asked *after* the head check, and that order is the whole of its safety:
    // asked before, an entry whose entered revision had landed while its pull
    // request went on to propose more was closed as merged with that new work
    // unlanded. What the question has to be about is the revision the pull
    // request proposes now, which is what the check above establishes this is.
    if (reached === null) {
      unbuilt.push({
        pr: entry.pr,
        reason: `could not tell whether ${entry.head} is in ${target}`,
      });
      continue;
    }
    if (reached.has(entry.head)) {
      // The record of the merge, where the interrupted pass did not get to it.
      // `head` is a revision the pull request proposed, which is what hub.md
      // §10 asks of a merge event; `mergeCommit` is what carried it in. Only
      // where it is still open: a pass can die *between* this record and the
      // `queue.left` beside it, and the second attempt must finish the job
      // rather than say the same thing twice.
      if (pullRequest.state === "open") {
        if (
          !input.dryRun &&
          !(yield* mergeObserved(
            entry.pr,
            entry.head,
            yield* carriedBy(entry.head, from, rules.queueDepth),
          ))
        )
          continue;
      }
      yield* drop(entry.pr, "landed");
      continue;
    }

    // Merged without reaching this branch: it has stopped being a candidate for
    // it. Asked *after* containment, because a pass that wrote `pr.merged` and
    // died before the `queue.left` beside it leaves a pull request that is
    // merged *and* landed — and read in the other order, the recovery above
    // became unreachable the moment it had written its first record, which is
    // precisely the interruption it exists for.
    if (pullRequest.state !== "open") {
      yield* drop(entry.pr, "stale");
      continue;
    }

    // Stacked on something that is not under it yet. Asked below everything
    // that settles an entry on its own account, for the reason the depth check
    // is: whether a pull request is still a candidate is a fact about it, and
    // a stack it sits in must not keep it queued past that.
    if (cyclic.has(entry.pr)) {
      unbuilt.push({
        pr: entry.pr,
        reason: `stacks on ${entry.after.join(", ")} in a cycle; enter one of them again without --after`,
      });
      continue;
    }
    const blocked = yield* stackedOn(entry);
    if (blocked !== null) {
      if (blocked.abandoned) yield* drop(entry.pr, "stale", { pullRequest });
      else unbuilt.push({ pr: entry.pr, reason: blocked.reason });
      continue;
    }

    // And an entry the branch's own rules do not yet admit is one this pass
    // must not put at the head of a chain. Built anyway, it blocked every
    // approved entry behind it for as long as it went unapproved — and when its
    // code broke the next candidate's check, the eviction loop read the first
    // failing step and wrote a permanent `queue.left(failed)` against the entry
    // that had done nothing wrong.
    //
    // Only the rules that are about the *pull request*. Checks are not among
    // them: those are about the candidate, which does not exist until this pass
    // builds it, and deciding them here would be the runner judging what the
    // boundary judges. This is ordering, not authorization — the boundary still
    // refuses anything this lets through.
    //
    // And only where the boundary applies them at all. `protectedBranch`
    // returns before any of this on a branch that asks nothing of the revision
    // arriving on it, so applying them here regardless made the runner stricter
    // than the judge and stalled entries it would have landed.
    // Bounded by what the boundary will actually walk. Past the ceiling
    // `candidateChain` reads a push as not a chain at all, so building beyond
    // it publishes candidates and records that can never land — work nobody
    // asked for on a ref that only grows.
    //
    // Below everything that *settles* an entry, and deliberately: how deep this
    // pass will build is a fact about the pass, and whether a pull request is
    // still a candidate for this branch is a fact about the pull request. Asked
    // first, an entry that closed, landed or was retargeted while `queueDepth`
    // entries sat stuck ahead of it was never settled at all — no `queue.left`,
    // so it kept its place and its published branch for as long as the queue
    // stayed stuck, and `queue enter` refuses a closed pull request, so nothing
    // could clear it either. The same failure the closed-before-moved order
    // above exists to prevent, reached the other way round.
    if (position >= rules.queueDepth) {
      unbuilt.push({
        pr: entry.pr,
        reason: `this branch takes chains ${String(rules.queueDepth)} deep, and this pass is full`,
      });
      continue;
    }

    const reviewed = Policy.isProtected(rules, target) && Policy.needsReview(rules);
    // The boundary's own count, not `approvals()` alone: where a repository
    // configures external review, the judge this candidate will meet counts
    // eligible external approvals too, and a runner that does not marks every
    // such entry unbuilt for a bar the pull request has in fact cleared —
    // a queue that never drains for pull requests that would land by hand.
    const counted = reviewed
      ? yield* Policy.approvalsFor({
          genesis,
          pullRequest,
          id: entry.pr,
          ref: target,
          rules,
        })
      : { count: 0, stale: null };
    if (reviewed && counted.count < rules.requiredApprovals) {
      unbuilt.push({
        pr: entry.pr,
        reason: `has ${String(counted.count)} approvals of its current revision, and ${String(rules.requiredApprovals)} are required`,
      });
      continue;
    }
    if (
      reviewed &&
      rules.requireResolvedThreads &&
      pullRequest.threads.some((thread) => !thread.resolved)
    ) {
      unbuilt.push({ pr: entry.pr, reason: "has unresolved review threads" });
      continue;
    }

    // A replica that does not hold one entry's objects is a runner that cannot
    // build *that* entry. Letting the failure escape stopped the whole pass, so
    // one unfetched head blocked every other pull request in the queue, on
    // every later run, with nothing in the output naming the cause.
    const merged = yield* settled(repository.mergeTree({ ours: tip, theirs: entry.head }));
    if ("_tag" in merged) {
      // A fact about this replica rather than about the entry, so nothing is
      // written: it stays queued, and whoever holds the objects builds it.
      unbuilt.push({ pr: entry.pr, reason: `${entry.head} could not be merged: ${merged._tag}` });
      continue;
    }
    // Predicted, not discovered: the same merge the boundary will recompute,
    // asked before anything is built rather than after a test run fails.
    //
    // But *what* it conflicts with decides whether the entry is at fault. This
    // merge is onto the chain tip, which carries every entry ahead of it — so a
    // conflict here may be with the batch rather than with the branch, and the
    // batch is provisional: the entry it clashed with may never land. Dropping
    // on that was a permanent `queue.left` for a disagreement that might never
    // have existed. Only a conflict with the branch itself — what this entry
    // actually proposes to merge into — is the entry's own problem.
    if (merged.conflicts.length > 0) {
      const withBranch =
        tip === from
          ? merged
          : yield* settled(repository.mergeTree({ ours: from, theirs: entry.head }));
      if ("_tag" in withBranch) {
        // The same rule every other read failure here follows: this says what
        // *this replica* could not read, which is no basis for a permanent
        // record about somebody else's work.
        unbuilt.push({
          pr: entry.pr,
          reason: `could not be merged against ${target}: ${withBranch._tag}`,
        });
        continue;
      }
      if (withBranch.conflicts.length === 0) {
        // Clean against the branch, so it waits for a pass this batch does not
        // stand in the way of. Nothing recorded: the queue has said nothing
        // about it, because there is nothing settled to say.
        unbuilt.push({
          pr: entry.pr,
          reason: `conflicts with the batch ahead of it in ${merged.conflicts
            .map((conflict) => conflict.path)
            .join(", ")}`,
        });
        continue;
      }
      yield* drop(entry.pr, "conflict", {
        pullRequest,
        paths: withBranch.conflicts.map((conflict) => conflict.path),
      });
      continue;
    }

    position += 1;
    const branch = branchOf(entry.pr);
    const candidate = yield* repository.commitTree({
      tree: merged.tree,
      parents: [tip, entry.head],
      message: `queue: ${entry.pr} onto ${target}\n`,
      author: yield* candidateSignature(tip, entry.head),
    });
    chain.push({
      pr: entry.pr,
      commit: candidate,
      head: entry.head,
      branch,
      checks: pullRequest.checks,
      pullRequest,
    });
    built.push({ pr: entry.pr, commit: candidate });

    // Recorded only where it differs from what the queue already says. A
    // candidate is a pure function of what it merges, so an unchanged batch
    // rebuilds the identical commit — and appending that every pass would grow
    // an undeletable ref towards the ceiling a fold will walk, at which point
    // the queue becomes unreadable and unremovable at once. The branch is
    // written unconditionally, because it is cheap and may have been deleted.
    const unchanged =
      // Not after a reset this pass wrote. `state` was projected before it, so
      // an identically rebuilt candidate looked unchanged against a record the
      // reset had just cleared — and skipping it left the projection showing no
      // candidate for an entry whose branch exists, for good.
      !reset &&
      entry.candidate !== null &&
      entry.candidate.commit === candidate &&
      entry.candidate.onto === tip &&
      entry.candidate.branch === branch;
    if (!input.dryRun) {
      // Under `"tip"` which branches exist is how CI is told what to run, so
      // publishing waits until the pass knows which steps it is asking about.
      if (!tipChecks) {
        yield* repository.setRef({ name: branch, to: candidate });
        candidateTips.set(branch, candidate);
      }
      if (!unchanged) {
        yield* Queue.candidate({
          repo: genesis.repoId,
          queue: state.queue,
          pr: entry.pr,
          commit: candidate,
          onto: tip,
          branch,
          key: input.key,
        });
      }
    }
    tip = candidate;
  }

  // A required check that came back *failing* against a candidate is the one
  // outcome that says the entry itself is the problem, so it is evicted rather
  // than left to block everything behind it for ever. "Has not run" is not
  // failure and must not be read as one — a batch waiting on CI is the ordinary
  // case, and `checksPassedAt` cannot tell the two apart, so the status is read
  // here rather than inferred from a boolean.
  const failing = (step: (typeof chain)[number]): HubProjection.Check | null => {
    for (const name of rules.requiredChecks) {
      const check = step.checks.find(
        (candidate) => candidate.name === name && candidate.head === step.commit,
      );
      // Any completed status that is not success. `neutral` is a report, not a
      // pass — `checksPassedAt` requires success — so an entry whose required
      // check came back neutral could never land and, recognised as neither
      // failing nor green, was never evicted either: it and everything behind
      // it stalled for good. Only `started` is still waiting.
      if (check !== undefined && check.status !== "started" && check.status !== "success") {
        return check;
      }
    }
    return null;
  };
  /** Whether every required check has come back successful against this step. */
  const green = (step: (typeof chain)[number]): boolean =>
    rules.requiredChecks.every((name) =>
      step.checks.some(
        (candidate) =>
          candidate.name === name &&
          candidate.head === step.commit &&
          candidate.status === "success",
      ),
    );
  // The longest prefix the boundary will take. Asked of the boundary rather
  // than re-derived here, so a runner can never believe something is landable
  // that a push of the same commit would be refused — and so the rule stays in
  // one place when it changes.
  //
  // Front to back, and it stops at the first refusal. A step is judged on
  // itself and everything before it and on nothing after, so the steps the
  // boundary accepts are a prefix — which means walking forwards finds the same
  // answer as walking backwards while paying for it very differently. Backwards
  // asked about the whole chain first, and each ask re-derives every merge
  // beneath it, so the ordinary case — a batch waiting on checks, nothing green
  // yet — was also the most expensive, on a path a wake fires repeatedly.
  //
  // The caches are shared across the asks for the same reason: a pull request
  // folded for one prefix is the same pull request in the next.
  const folds: Policy.FoldCache = new Map();
  const mentions: Policy.MentionCache = new Map();
  // And the merges, which is the expensive one: each ask re-derives the whole
  // chain beneath it, so without this a pass waiting on a check part-way up a
  // deep chain paid for the same merges again on every wake.
  const merges: Policy.MergeCache = new Map();
  let landedAt = -1;
  // Under `"tip"` the steps the boundary accepts are no longer a prefix: a step
  // needs its own checks only when it is the one being landed, so the green
  // steps are the landable ones, and the highest of them carries the most.
  // Asked from the top down, and only of steps already green here, so a batch
  // still waiting on CI costs one evaluation — of its top, for the reason.
  if (tipChecks) {
    const asks = [...chain.keys()].filter((at) => green(chain[at]!)).reverse();
    if (asks.length === 0 && chain.length > 0) asks.push(chain.length - 1);
    for (const at of asks) {
      const decision = yield* Policy.evaluate({
        update: { name: target, value: chain[at]!.commit },
        principal,
        genesis,
        trust,
        rules,
        folds,
        mentions,
        merges,
      });
      if (decision.ok) {
        landedAt = at;
        refused.length = 0;
        break;
      }
      if (refused.length === 0) refused.push({ pr: chain[at]!.pr, reason: decision.reason });
    }
  }
  for (const [at, step] of tipChecks ? [] : chain.entries()) {
    const decision = yield* Policy.evaluate({
      update: { name: target, value: step.commit },
      principal,
      genesis,
      trust,
      rules,
      folds,
      mentions,
      merges,
    });
    if (!decision.ok) {
      // Kept, not discarded. A pass that refused every candidate used to report
      // an empty `landed` and nothing else, which reads exactly like a pass
      // with nothing to do — and the two want very different responses. This is
      // where an operator reads that a branch requires a check nothing has run.
      refused.push({ pr: step.pr, reason: decision.reason });
      break;
    }
    landedAt = at;
  }

  const landed: Array<string> = [];
  /** Whether somebody else moved the branch while this pass was building. */
  let raced = false;
  /** What a dry run would have landed; empty on a pass that actually lands. */
  const wouldLand: Array<string> = [];
  if (landedAt >= 0 && !input.dryRun) {
    const top = chain[landedAt]!;
    // The value the judgement was made against travels with the write, exactly
    // as it does on the receive-pack path: a push landing in between fails the
    // swap rather than being overwritten by this one.
    //
    // And `receive` rather than `setRef`, which is what makes that "exactly"
    // true. `receive` is the ref phase — the hook chain, then one all-or-nothing
    // update — and `setRef` is the same compare-and-swap with the chain left
    // out. A queue lands unattended and often, so a landing nothing hears about
    // is a mirror that quietly stops receiving what this branch takes, and a
    // subscriber that stops being told. Everything else is the same call: the
    // name, the value and the `expected` the judgement was made against.
    const received = yield* repository
      .receive([{ name: target, value: top.commit, expected: held, reason: "queue: land" }])
      .pipe(Effect.catchTag("HookRejected", (error) => Effect.succeed(error)));
    if ("_tag" in received) {
      // A hook refusing is the repository saying no. The pass has a word for
      // that — it is the same answer the boundary gives, arriving from the
      // other side of it — so it joins `refused` rather than failing the pass:
      // the candidates stand and the next wake asks again.
      //
      // Kept out of the swap's own losing branch below, deliberately. That one
      // is about somebody else having moved the branch, and a hook refusal
      // moved nothing: reported there, it would send a reader looking for a
      // push that never happened, and would append a `queue.reset` anchored at
      // a tip that never changed.
      refused.push({ pr: top.pr, reason: `a hook refused the landing: ${received.message}` });
    } else if (received.at(0)?.ok === true) {
      for (const step of chain.slice(0, landedAt + 1)) {
        // Naming the revision the pull request actually proposed, which is what
        // hub.md §10 requires of a merge event; the branch holds the candidate,
        // whose second parent *is* that revision, so ancestry says the rest.
        if (yield* mergeObserved(step.pr, step.head, step.commit)) {
          yield* leaveObserved(step.pr, "landed");
        }
        landed.push(step.pr);
      }
    } else {
      // Somebody else moved the branch while this pass was building. Nothing
      // was lost; the next pass rebuilds on what they left — but a pass that
      // reported an empty `landed` and nothing else here read exactly like a
      // pass with nothing to do, which is the ambiguity `refused` exists to
      // remove. Said out loud, and `reset` says a record was written.
      const now = yield* repository.resolve(target);
      raced = true;
      if (now === from) {
        // Nobody moved it: the branch is exactly where this pass found it, so
        // the store refused the write rather than losing a race — a stale lock
        // file, a directory in the way, a full disk. That is a fact about this
        // replica, and the rule everywhere here is that one writes nothing: a
        // `queue.reset` anchored at an unchanged tip is a permanent record of
        // nothing, appended again on every wake, on the one ref that cannot be
        // shortened.
        //
        // Asked as "did it move?" rather than by reading the store's reason,
        // which is prose and is `ref moved` where the store gave none.
        //
        // `receive` fills in `ref moved` where the store named no reason of its
        // own, and this is the branch that has just established nothing moved —
        // so that one word is dropped rather than repeated back. Wording only:
        // what decided this was the tip, not the prose.
        const said = received.at(0)?.reason;
        refused.push({
          pr: top.pr,
          reason: `${target} could not be written: ${
            said === undefined || said === "ref moved" ? "the store refused the update" : said
          }`,
        });
      } else if (now === null) {
        // Deleted, not moved. There is no revision to anchor a reset at, and
        // falling back to the tip this pass started from recorded — permanently
        // — that the branch holds what it does not hold, in the same result
        // that reports `to: null`. Nothing is written instead: a branch that
        // comes back is a tip no recorded candidate sits on, which is exactly
        // what the next pass reads as a reset, at the anchor it really has.
        refused.push({
          pr: top.pr,
          reason: `${target} was deleted while this pass was building`,
        });
      } else {
        reset = true;
        refused.push({
          pr: top.pr,
          reason: `${target} moved from ${from} to ${now} while this pass was building`,
        });
        yield* Queue.reset({ repo: genesis.repoId, queue: state.queue, at: now, key: input.key });
      }
    }
  } else if (landedAt >= 0) {
    // A dry run moved nothing, so nothing landed. Reported separately rather
    // than in `landed`, because a hook gating on that field would read an
    // untouched branch as a merged one — and `dryRun: true` beside it is not
    // something a shell one-liner is going to check.
    for (const step of chain.slice(0, landedAt + 1)) wouldLand.push(step.pr);
  }

  //
  // And only the *first* of them. A candidate contains every step beneath it,
  // so one broken pull request fails the checks on every candidate above it as
  // well — evicting them all would take the whole batch out for one entry's
  // fault, permanently, on a ref nothing can shorten. The same distinction the
  // conflict path makes between the batch and the branch, arrived at from the
  // other side: the steps behind a failure are victims of it, not causes.
  // Skipped where the swap was lost: the branch moved, so the chain those
  // checks ran against is not a combination anybody is proposing any more, and
  // a permanent eviction on stale evidence is the same mistake as dropping an
  // entry that merely conflicted with the batch.
  const remaining = raced ? [] : chain.slice(landed.length + wouldLand.length);
  /** Steps whose branches this pass keeps published for CI under `"tip"`. */
  const probing = new Set<string>();
  const retried: Array<{ readonly pr: string; readonly check: string }> = [];
  const wouldRetry: Array<{ readonly pr: string; readonly check: string }> = [];
  // The cause of a red result, settled: rerun it while the budget lasts
  // (§6.4), and evict it once it is spent. A retry already asked about this
  // exact result is CI's move, so the entry waits and keeps its branch.
  const blame = Effect.fn("queue.blame")(function* (
    step: (typeof chain)[number],
    check: HubProjection.Check,
  ) {
    const asked = state.retries.filter(
      (held) => held.pr === step.pr && held.commit === step.commit,
    );
    const failedAt = check.at.toISOString();
    if (asked.some((held) => held.check === check.name && held.failedAt === failedAt)) {
      probing.add(step.pr);
      return;
    }
    if (asked.length < input.retries && Queue.isCheckName(check.name)) {
      probing.add(step.pr);
      if (input.dryRun) {
        wouldRetry.push({ pr: step.pr, check: check.name });
        return;
      }
      yield* Queue.retry({
        repo: genesis.repoId,
        queue: state.queue,
        pr: step.pr,
        commit: step.commit,
        check: check.name,
        failedAt: check.at,
        key: input.key,
      });
      retried.push({ pr: step.pr, check: check.name });
      return;
    }
    yield* drop(step.pr, "failed", {
      pullRequest: step.pullRequest,
      // Recorded only where the name is one the namespace can carry; the card
      // still has the candidate either way.
      failure: Queue.isCheckName(check.name)
        ? { commit: step.commit, check: check.name }
        : undefined,
    });
  });

  if (tipChecks) {
    const next = bisect(
      remaining.map((step) => (failing(step) !== null ? "red" : green(step) ? "green" : "pending")),
    );
    const culprit = next.kind === "culprit" ? remaining[next.at] : undefined;
    const cause = culprit === undefined ? null : failing(culprit);
    if (culprit !== undefined && cause !== null) {
      yield* blame(culprit, cause);
    } else if (next.kind === "probe") {
      probing.add(remaining[next.at]!.pr);
    }
  } else {
    for (const step of remaining) {
      const check = failing(step);
      if (check !== null) {
        yield* blame(step, check);
        break;
      }
      // And only where everything beneath it has actually reported. A candidate
      // contains every step under it, so a red one under a *pending* one says
      // nothing about which of them broke — blaming the red one there evicted a
      // pull request for a change that had not been tested yet, permanently.
      if (!green(step)) break;
    }
  }

  // What CI is asked to run under `"tip"`: the probe's branch is published,
  // and every other step's is taken down — compared against what this pass
  // saw, so a concurrent runner's newer branch is left alone.
  if (tipChecks && !input.dryRun) {
    for (const step of remaining) {
      if (outcomes.has(step.pr)) continue;
      const seen = candidateTips.get(step.branch) ?? null;
      if (probing.has(step.pr)) {
        if (seen !== step.commit) {
          yield* repository.setRef({ name: step.branch, to: step.commit });
          candidateTips.set(step.branch, step.commit);
        }
      } else if (seen !== null) {
        yield* repository.deleteRef(step.branch, seen);
        candidateTips.set(step.branch, null);
      }
    }
  }

  const waiting = chain
    .slice(landed.length + wouldLand.length)
    .filter((step) => ![...dropped, ...wouldDrop].some((entry) => entry.pr === step.pr));

  // Candidate branches are ordinary branches, so they are cleaned up like
  // ordinary branches: a candidate whose entry this pass *settled* is one
  // nothing will fetch again, and leaving it behind pins its objects out of
  // reach of collection for good.
  //
  // Only what this pass settled, and named exactly. Sweeping the prefix for
  // anything a keep-list did not mention read the queue as it stood when the
  // pass began, so it deleted a concurrent runner's freshly published candidate
  // — still named by its own `queue.candidate` record — and any branch a person
  // happened to keep under the same prefix. A pull request this pass landed or
  // dropped is the one thing it knows is finished.
  if (!input.dryRun) {
    for (const pr of settledEntries) {
      const branch = branchOf(pr);
      const expected = candidateTips.get(branch) ?? null;
      // Cleanup owns the observed candidate, never a replacement published by another writer.
      if (expected !== null) yield* repository.deleteRef(branch, expected);
    }
  }

  // And now say what was appended, to the same chain the landing went through.
  // `postReceive` is exactly "these refs are durable now", which is what this
  // is: `receive` builds the same call from its own results. Announced in one
  // batch at the end rather than per append, so a mirror takes one push for the
  // pass instead of one per record.
  if (!input.dryRun) {
    const appended: Array<GitRepository.ReceiveResult> = [];
    for (const ref of hubRefs) {
      const now = yield* repository.resolve(ref);
      const before = hubBefore.get(ref) ?? null;
      // `to: null` included, which is a deletion rather than nothing: a
      // candidate branch this pass swept is one a mirror must sweep too, and
      // left behind there it pins its objects out of reach of collection on a
      // repository nobody is going to look at.
      if (now !== before) appended.push({ ref, from: before, to: now, ok: true });
    }
    if (appended.length > 0) yield* (yield* GitRepository.Hooks).postReceive(appended);
  }

  return {
    queue: state.queue,
    target,
    from,
    to: yield* repository.resolve(target),
    landed,
    wouldLand,
    built,
    dropped,
    wouldDrop,
    unbuilt,
    waiting: waiting.map((step) => step.pr),
    refused,
    // What was written, and what a rehearsal would have written — the same
    // split `landed`/`wouldLand` and `dropped`/`wouldDrop` make, for the same
    // reason: a dry run records nothing, so nothing was reset.
    reset: input.dryRun ? false : reset,
    wouldReset: input.dryRun ? reset : false,
    cards,
    probes: tipChecks
      ? remaining.filter((step) => probing.has(step.pr)).map((step) => step.pr)
      : waiting.map((step) => step.pr),
    retried,
    wouldRetry,
    dryRun: input.dryRun,
  } satisfies Pass;
});

const run = Command.make(
  "run",
  {
    root: rootFlag,
    key: keyFlag,
    queue: Flag.String("queue").pipe(Flag.withDefault("")),
    target: Flag.String("target").pipe(Flag.withDefault("")),
    dryRun: Flag.Boolean("dry-run").pipe(
      Flag.withDefault(false),
      Flag.withDescription("Say what one pass would do, moving no ref and recording nothing"),
    ),
    notify: Flag.Boolean("notify").pipe(
      Flag.withDefault(true),
      Flag.withDescription(
        "Deliver to subscribers and forward to mirrors when a batch lands (--no-notify to skip)",
      ),
    ),
    ownerTtl: ownerTtlFlag,
    retries: retriesFlag,
    repo: repoArgument,
  },
  ({ dryRun, key, notify, ownerTtl, queue, repo, retries, root, target }) =>
    Effect.gen(function* () {
      const signer = yield* readPrivateKey(key);
      if (ownerTtl < 0 || retries < 0) {
        return yield* new Invalid({
          field: "run",
          reason: "--owner-ttl and --retries may not be negative",
        });
      }
      // Landing is the one thing a queue does that anybody outside this
      // repository is waiting on, so the chain is on unless it is turned off.
      // Off is for a runner whose landings something else is already
      // announcing — a replica that pushes onward under its own name.
      const outcome = yield* withRepo(
        root,
        repo,
        pass({
          repo,
          queue,
          target,
          key: signer,
          dryRun,
          ownerTtlSeconds: ownerTtl,
          retries,
        }),
        { notify },
      );
      yield* Console.log(JSON.stringify(outcome, null, 2));
    }),
);

export const queueCommand = Command.make("queue", {}, () =>
  Console.log("git+ queue <open|enter|leave|run|close|list|show> — see --help"),
).pipe(
  Command.withSubcommands([
    open.pipe(Command.withDescription("Start a queue for a branch")),
    enter.pipe(Command.withDescription("Offer a pull request for landing")),
    leave.pipe(Command.withDescription("Take a pull request back out")),
    run.pipe(Command.withDescription("Build candidates and land what the boundary allows")),
    close.pipe(Command.withDescription("End a queue, so a fresh one can take over")),
    list.pipe(Command.withDescription("Every queue this repository holds")),
    show.pipe(Command.withDescription("What one queue amounts to now")),
  ]),
);
