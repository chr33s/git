/**
 * The queue's own records, and what a reader makes of them.
 *
 * Nothing here authorizes anything — the boundary re-derives every merge it
 * accepts and never reads these refs — so what is worth checking is that the
 * record says what happened: which entries are live, in what order, and which
 * candidate belongs to which entry after a head moves or the target does.
 */
import assert from "node:assert/strict";
import { describe, it } from "@effect/vitest";

import { Effect, Layer } from "effect";

import { fingerprint, generate, type PrivateKey } from "../crypto/SshSignature.ts";
import { EMPTY_TREE_OID, type Signature } from "../git/Format.ts";
import { stores } from "../git/Memory.ts";
import * as GitRepository from "../git/Repository.ts";
import { Repository } from "../git/Repository.ts";
import { ObjectStore } from "../git/Store.ts";
import * as Event from "./Event.ts";
import * as Queue from "./Queue.ts";

const scenario = <A, E>(effect: Effect.Effect<A, E, Repository | ObjectStore>) =>
  Effect.runPromise(
    effect.pipe(
      Effect.provide(
        GitRepository.layer.pipe(
          Layer.provide(GitRepository.hooksNoop),
          Layer.provideMerge(stores),
        ),
      ),
    ),
  );

const author: Signature = {
  name: "Runner",
  email: "runner@example.com",
  at: new Date(1_700_000_000_000),
  offset: 0,
};

const REPO = "SHA256:test";

/** A commit to point events at; what it contains is beside the point here. */
const commitOf = (message: string) =>
  Effect.flatMap(Repository, (repository) =>
    repository.commitTree({ tree: EMPTY_TREE_OID, parents: [], message, author }),
  );

interface World {
  readonly key: PrivateKey;
  readonly queue: string;
}

const opened = Effect.fn("test.opened")(function* (target = "refs/heads/main") {
  const key = yield* generate("runner@example.com");
  const { queue } = yield* Queue.open({ repo: REPO, target, key });
  return { key, queue } satisfies World;
});

describe("hub Queue", () => {
  for (const concurrent of ["none", "another entry", "same-head re-entry"]) {
    it.effect(`settles the observed occurrence with ${concurrent} during append`, () =>
      Effect.promise(async () => {
        await scenario(
          Effect.gen(function* () {
            const repository = yield* Repository;
            const { key, queue } = yield* opened();
            const pr = Event.newId();
            const head = yield* commitOf("proposal");
            const entered = yield* Queue.enter({ repo: REPO, queue, pr, head, key });
            let injected = false;
            const racing = Repository.of({
              ...repository,
              setRef: Effect.fn("test.queue.setRef")(function* (input) {
                if (!injected && input.name === Queue.refOf(queue)) {
                  injected = true;
                  if (concurrent === "same-head re-entry") {
                    yield* Queue.leave({ repo: REPO, queue, pr, key, reason: "withdrawn" }).pipe(
                      Effect.provideService(Repository, repository),
                      Effect.catchTag("RequestLimitExceeded", Effect.die),
                    );
                    yield* Queue.enter({ repo: REPO, queue, pr, head, key }).pipe(
                      Effect.provideService(Repository, repository),
                    );
                  } else if (concurrent === "another entry") {
                    yield* Queue.enter({ repo: REPO, queue, pr: Event.newId(), head, key }).pipe(
                      Effect.provideService(Repository, repository),
                    );
                  }
                }
                return yield* repository.setRef(input);
              }),
            });
            const result = yield* Queue.leave({
              repo: REPO,
              queue,
              pr,
              key,
              entered,
              reason: "failed",
            }).pipe(Effect.provideService(Repository, racing));
            const current = yield* Queue.project(queue);
            assert.equal(injected, true);
            if (concurrent === "same-head re-entry") {
              assert.equal(result, null);
              assert.equal(current.entries[0]?.pr, pr);
              assert.equal(current.entries[0]?.head, head);
              assert.notEqual(current.entries[0]?.entered, entered);
              assert.deepEqual(
                current.left.map(({ pr: who, reason }) => ({ pr: who, reason })),
                [{ pr, reason: "withdrawn" }],
              );
            } else {
              assert.notEqual(result, null);
              assert.equal(
                current.entries.some((entry) => entry.pr === pr),
                false,
              );
              assert.equal(current.entries.length, concurrent === "another entry" ? 1 : 0);
            }
          }),
        );
      }),
    );
  }

  it.effect("records what a queue is for", () =>
    Effect.promise(async () => {
      const state = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          return yield* Queue.project(world.queue);
        }),
      );
      assert.equal(state.exists, true);
      assert.equal(state.target, "refs/heads/main");
      assert.deepEqual(state.entries, []);
    }),
  );

  it.effect("keeps entries in the order they were entered", () =>
    Effect.promise(async () => {
      const state = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          const first = Event.newId();
          const second = Event.newId();
          for (const [pr, message] of [
            [first, "a"],
            [second, "b"],
          ] as const) {
            yield* Queue.enter({
              repo: REPO,
              queue: world.queue,
              pr,
              head: yield* commitOf(message),
              key: world.key,
            });
          }
          return { state: yield* Queue.project(world.queue), first, second };
        }),
      );
      assert.deepEqual(
        state.state.entries.map((entry) => entry.pr),
        [state.first, state.second],
      );
    }),
  );

  it.effect("drops an entry's candidate when its head moves", () =>
    Effect.promise(async () => {
      // A candidate built from the revision before the move is exactly what a
      // moved head invalidates, so re-entering must not leave it attached.
      const state = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          const pr = Event.newId();
          const head = yield* commitOf("first");
          yield* Queue.enter({ repo: REPO, queue: world.queue, pr, head, key: world.key });
          yield* Queue.candidate({
            repo: REPO,
            queue: world.queue,
            pr,
            commit: yield* commitOf("candidate"),
            onto: yield* commitOf("onto"),
            branch: "refs/heads/queue/main/1",
            key: world.key,
          });
          const built = yield* Queue.project(world.queue);

          const moved = yield* commitOf("second");
          yield* Queue.enter({ repo: REPO, queue: world.queue, pr, head: moved, key: world.key });
          return { built, after: yield* Queue.project(world.queue), moved };
        }),
      );
      assert.notEqual(state.built.entries[0]?.candidate, null);
      assert.equal(state.after.entries.length, 1);
      assert.equal(state.after.entries[0]?.head, state.moved);
      assert.equal(state.after.entries[0]?.candidate, null);
    }),
  );

  it.effect("clears candidates on a reset and keeps the entries", () =>
    Effect.promise(async () => {
      // What a reset invalidates is the chain, not anybody's intention to land.
      const state = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          const pr = Event.newId();
          yield* Queue.enter({
            repo: REPO,
            queue: world.queue,
            pr,
            head: yield* commitOf("head"),
            key: world.key,
          });
          yield* Queue.candidate({
            repo: REPO,
            queue: world.queue,
            pr,
            commit: yield* commitOf("candidate"),
            onto: yield* commitOf("onto"),
            branch: "refs/heads/queue/main/1",
            key: world.key,
          });
          yield* Queue.reset({
            repo: REPO,
            queue: world.queue,
            at: yield* commitOf("moved"),
            key: world.key,
          });
          return yield* Queue.project(world.queue);
        }),
      );
      assert.equal(state.entries.length, 1, "still queued");
      assert.equal(state.entries[0]?.candidate, null, "but nothing built on the old tip");
      assert.equal(state.resets, 1);
    }),
  );

  it.effect("takes an entry out, and puts it back when it is entered again", () =>
    Effect.promise(async () => {
      const state = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          const pr = Event.newId();
          const head = yield* commitOf("head");
          yield* Queue.enter({ repo: REPO, queue: world.queue, pr, head, key: world.key });
          yield* Queue.leave({
            repo: REPO,
            queue: world.queue,
            pr,
            reason: "withdrawn",
            key: world.key,
          });
          const gone = yield* Queue.project(world.queue);
          yield* Queue.enter({ repo: REPO, queue: world.queue, pr, head, key: world.key });
          return { gone, back: yield* Queue.project(world.queue) };
        }),
      );
      assert.deepEqual(state.gone.entries, []);
      assert.deepEqual(
        state.gone.left.map(({ pr, reason }) => ({ pr, reason })),
        [{ pr: state.gone.left[0]?.pr ?? "", reason: "withdrawn" }],
      );
      assert.equal(state.gone.left[0]?.commit, null, "a withdrawal names no failed candidate");
      assert.equal(state.back.entries.length, 1, "leaving is undone by saying the opposite");
    }),
  );

  it.effect("ignores a candidate for something that is not queued", () =>
    Effect.promise(async () => {
      const state = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          yield* Queue.candidate({
            repo: REPO,
            queue: world.queue,
            pr: Event.newId(),
            commit: yield* commitOf("candidate"),
            onto: yield* commitOf("onto"),
            branch: "refs/heads/queue/main/1",
            key: world.key,
          });
          return yield* Queue.project(world.queue);
        }),
      );
      assert.deepEqual(state.entries, []);
      assert.equal(state.ignored.length, 1, "said out loud rather than swallowed");
    }),
  );

  it.effect("refuses a record naming something that cannot be an object id", () =>
    Effect.promise(async () => {
      const failure = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          const base = yield* Queue.context(REPO, world.queue);
          return yield* Queue.issue(
            { ...base, type: "queue.entered", pr: Event.newId(), head: "../HEAD" },
            world.key,
          ).pipe(Effect.flip);
        }),
      );
      assert.equal(failure._tag, "Invalid");
      assert.match(failure.reason, /hash-qualified object id/);
    }),
  );

  it.effect("refuses a record naming something that cannot be a pull request", () =>
    Effect.promise(async () => {
      const failure = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          const base = yield* Queue.context(REPO, world.queue);
          return yield* Queue.issue(
            {
              ...base,
              type: "queue.entered",
              pr: "not/one/component",
              head: Event.qualify(yield* commitOf("head")),
            },
            world.key,
          ).pipe(Effect.flip);
        }),
      );
      assert.equal(failure._tag, "Invalid");
      assert.match(failure.reason, /one ref path component/);
    }),
  );

  it.effect("ends a queue for any member holding the capability", () =>
    Effect.promise(async () => {
      // Unlike a task close, which is its opener's alone. What comes back cheaply
      // may be done by anybody and what does not stays with whoever started it:
      // ending a queue destroys nothing, and the alternative is worse than the
      // abuse it would prevent — this is the one hub ref that grows without
      // bound, so a queue nobody can end is one that eventually crosses the
      // ceiling, and a lost opening key would strand it there for good.
      const state = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          const stranger = yield* generate("stranger@example.com");
          const base = yield* Queue.context(REPO, world.queue);
          yield* Queue.issue({ ...base, type: "queue.closed", reason: "rotated" }, stranger);
          return yield* Queue.project(world.queue);
        }),
      );
      assert.equal(state.closed, "rotated");
    }),
  );

  it.effect("names who opened a queue, so a caller can ask before acting", () =>
    Effect.promise(async () => {
      const state = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          return {
            projected: yield* Queue.project(world.queue),
            key: yield* fingerprint(world.key.publicKey),
          };
        }),
      );
      assert.equal(state.projected.openedBy, state.key);
    }),
  );

  it.effect("steps a closed queue aside from the branch it served", () =>
    Effect.promise(async () => {
      const found = await scenario(
        Effect.gen(function* () {
          const world = yield* opened("refs/heads/release");
          const live = yield* Queue.forTarget("refs/heads/release");
          yield* Queue.close({ repo: REPO, queue: world.queue, reason: "rotated", key: world.key });
          return { live, after: yield* Queue.forTarget("refs/heads/release") };
        }),
      );
      assert.notEqual(found.live.found, null);
      assert.equal(found.after.found, null, "so a fresh queue can take the branch over");
    }),
  );

  it.effect("admits nothing into a queue that has ended", () =>
    Effect.promise(async () => {
      // Unreachable through the verbs, which refuse a closed queue outright — but
      // a holder of this namespace's capability can append to any ref in it
      // directly, and an entry admitted after a close is one whose candidate
      // branch nothing will ever clean up.
      const state = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          yield* Queue.close({ repo: REPO, queue: world.queue, reason: "rotated", key: world.key });
          const base = yield* Queue.context(REPO, world.queue);
          yield* Queue.issue(
            {
              ...base,
              type: "queue.entered",
              pr: Event.newId(),
              head: Event.qualify(yield* commitOf("head")),
            },
            world.key,
          );
          return yield* Queue.project(world.queue);
        }),
      );
      assert.deepEqual(state.entries, []);
      assert.equal(state.ignored.length, 1, "said out loud rather than swallowed");
    }),
  );

  it.effect("reaches the live queue without reading the ones it replaced", () =>
    Effect.promise(async () => {
      // Ids are UUIDv7 and the design mandates rotation, so the ended queues pile
      // up behind the live one — and this runs on the path a wake fires per push,
      // at a signature verification per record.
      const found = await scenario(
        Effect.gen(function* () {
          const first = yield* opened("refs/heads/release");
          yield* Queue.close({ repo: REPO, queue: first.queue, reason: "rotated", key: first.key });
          const second = yield* opened("refs/heads/release");
          return { matched: yield* Queue.forTarget("refs/heads/release"), live: second.queue };
        }),
      );
      assert.equal(found.matched.found?.queue, found.live, "the newer one, and it stops there");
    }),
  );

  it.effect("finds a queue by the branch it serves", () =>
    Effect.promise(async () => {
      const found = await scenario(
        Effect.gen(function* () {
          const world = yield* opened("refs/heads/release");
          return {
            matching: yield* Queue.forTarget("refs/heads/release"),
            other: yield* Queue.forTarget("refs/heads/main"),
            queue: world.queue,
          };
        }),
      );
      assert.equal(found.matching.found?.queue, found.queue);
      assert.equal(found.other.found, null);
      assert.deepEqual(found.other.unreadable, [], "and nothing it could not read");
    }),
  );

  it.effect("names the ref a queue lives on, and reads it back", () =>
    Effect.sync(() => {
      const id = Event.newId();
      assert.equal(Queue.refOf(id), `refs/hub/queue/${id}`);
      assert.equal(Queue.queueOf(Queue.refOf(id)), id);
      assert.equal(Queue.queueOf("refs/hub/pr/x"), null);
      assert.equal(Queue.queueOf("refs/hub/queue/two/parts"), null);
    }),
  );

  it.effect("ignores every record nobody signed", () =>
    Effect.promise(async () => {
      // A record nobody signed decides nothing, here as everywhere: an append to
      // this ref needs `hub.queue`, but what the fold acts on is the signature.
      const state = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          const base = yield* Queue.context(REPO, world.queue);
          const payload: Queue.QueuePayload = {
            ...base,
            type: "queue.entered",
            pr: Event.newId(),
            head: Event.qualify(yield* commitOf("head")),
          };
          yield* Event.appendTo({
            ref: Queue.refOf(world.queue),
            message: "queue.entered\n",
            payload: Queue.encode(payload),
            signatures: [],
          });
          return yield* Queue.project(world.queue);
        }),
      );
      assert.deepEqual(state.entries, []);
      assert.equal(state.ignored.length, 1);
    }),
  );

  it.effect("records what an entry stacks on, and refuses stacking on itself", () =>
    Effect.promise(async () => {
      const outcome = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          const pr = Event.newId();
          const dependency = Event.newId();
          const head = yield* commitOf("stacked");
          yield* Queue.enter({ ...world, repo: REPO, pr, head, after: [dependency] });
          const self = yield* Queue.enter({ ...world, repo: REPO, pr, head, after: [pr] }).pipe(
            Effect.flip,
          );
          return { state: yield* Queue.project(world.queue), dependency, self };
        }),
      );
      assert.deepEqual(outcome.state.entries[0]?.after, [outcome.dependency]);
      assert.equal(outcome.self._tag, "Invalid");
      assert.equal(
        "field" in outcome.self ? outcome.self.field : "",
        "after",
        "an entry cannot wait for itself",
      );
    }),
  );

  it.effect("writes an unstacked entry exactly as it was written before stacks", () =>
    Effect.promise(async () => {
      // A record nobody stacks must not grow a field: replicas that predate
      // stacks read these refs too.
      const bytes = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          yield* Queue.enter({
            ...world,
            repo: REPO,
            pr: Event.newId(),
            head: yield* commitOf("plain"),
            after: [],
          });
          const walked = yield* Queue.entries(world.queue);
          return Queue.encode(walked.events.at(-1)!.payload);
        }),
      );
      assert.equal(new TextDecoder().decode(bytes).includes("after"), false);
    }),
  );

  it.effect("keeps what failed on a departure, and the retries asked before it", () =>
    Effect.promise(async () => {
      const state = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          const pr = Event.newId();
          const head = yield* commitOf("head");
          const candidate = yield* commitOf("candidate");
          yield* Queue.enter({ ...world, repo: REPO, pr, head });
          yield* Queue.retry({
            ...world,
            repo: REPO,
            pr,
            commit: candidate,
            check: "test",
            failedAt: new Date(1_700_000_000_000),
          });
          yield* Queue.leave({
            ...world,
            repo: REPO,
            pr,
            reason: "failed",
            failure: { commit: candidate, check: "test" },
          });
          // A retry for something no longer queued is one nobody will act on.
          yield* Queue.retry({
            ...world,
            repo: REPO,
            pr,
            commit: candidate,
            check: "test",
            failedAt: new Date(1_700_000_001_000),
          });
          return { state: yield* Queue.project(world.queue), candidate };
        }),
      );
      assert.equal(state.state.left[0]?.reason, "failed");
      assert.equal(state.state.left[0]?.commit, state.candidate);
      assert.equal(state.state.left[0]?.check, "test");
      assert.equal(state.state.retries.length, 1);
      assert.equal(state.state.ignored.length, 1);
    }),
  );

  it.effect("refuses a check name that reads like a sentence", () =>
    Effect.promise(async () => {
      // The namespace carries nothing anybody typed, which is why it has no
      // tombstone. A check name is held to the shape of an identifier so that
      // stays true.
      const refused = await scenario(
        Effect.gen(function* () {
          const world = yield* opened();
          const pr = Event.newId();
          yield* Queue.enter({ ...world, repo: REPO, pr, head: yield* commitOf("head") });
          return yield* Queue.retry({
            ...world,
            repo: REPO,
            pr,
            commit: yield* commitOf("candidate"),
            check: "my password is hunter2",
            failedAt: new Date(0),
          }).pipe(Effect.flip);
        }),
      );
      assert.equal("field" in refused ? refused.field : "", "check");
      assert.equal(Queue.isCheckName("ci/test:unit"), true);
    }),
  );
});
