/**
 * Task claims as leases, judged at the time each claim was made.
 *
 * These pin the three traces formal/task/TaskClaim.tla found: a claim that
 * lost a race must stay lost after the winner's lease runs out, a holder's
 * renewal must not be displaced by it, and a claim made while the task was
 * closed must not become the holder when it is reopened.
 */
import assert from "node:assert/strict";
import { describe, it } from "@effect/vitest";

import { Effect, Layer } from "effect";

import { fingerprint, generate, type PrivateKey } from "../crypto/SshSignature.ts";
import { stores } from "../git/Memory.ts";
import * as GitRepository from "../git/Repository.ts";
import { Repository } from "../git/Repository.ts";
import { ObjectStore } from "../git/Store.ts";
import * as Task from "./Task.ts";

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

const REPO = "SHA256:test";
const at = (seconds: number) => new Date(1_700_000_000_000 + seconds * 1000);

/** A claim written as if at `made`, holding until `until`. */
const claimAt = (task: string, key: PrivateKey, made: number, until: number) =>
  Effect.gen(function* () {
    const base = yield* Task.context(REPO, task);
    return yield* Task.issue(
      {
        ...base,
        issuedAt: at(made).toISOString(),
        type: "task.claimed",
        expiresAt: at(until).toISOString(),
      },
      key,
    );
  });

describe("hub Task claims", () => {
  it.effect("keeps a claim that lost the race lost once the winner's lease runs out", () =>
    Effect.promise(async () => {
      const outcome = await scenario(
        Effect.gen(function* () {
          const opener = yield* generate("opener@example.com");
          const first = yield* generate("first@example.com");
          const second = yield* generate("second@example.com");
          const { task } = yield* Task.open({ repo: REPO, title: "t", key: opener });
          yield* claimAt(task, first, 0, 100);
          // Racing: made while the first was live, with a longer lease.
          yield* claimAt(task, second, 10, 1000);
          return {
            during: yield* Task.project(task, at(50)),
            after: yield* Task.project(task, at(200)),
          };
        }),
      );
      assert.notEqual(outcome.during.claim, null);
      assert.equal(outcome.after.claim, null, "the loser backed off and holds nothing");
      assert.equal(outcome.after.available, true);
    }),
  );

  it.effect("lets a holder renew past a racing claim", () =>
    Effect.promise(async () => {
      const outcome = await scenario(
        Effect.gen(function* () {
          const opener = yield* generate("opener@example.com");
          const holder = yield* generate("holder@example.com");
          const racer = yield* generate("racer@example.com");
          const { task } = yield* Task.open({ repo: REPO, title: "t", key: opener });
          yield* claimAt(task, holder, 0, 100);
          yield* claimAt(task, racer, 10, 300);
          yield* claimAt(task, holder, 50, 400);
          return {
            state: yield* Task.project(task, at(200)),
            holder: yield* fingerprint(holder.publicKey),
          };
        }),
      );
      assert.equal(outcome.state.claim?.by, outcome.holder, "the renewal kept the lease");
    }),
  );

  it.effect("does not hand a reopened task to a claim made while it was closed", () =>
    Effect.promise(async () => {
      const outcome = await scenario(
        Effect.gen(function* () {
          const opener = yield* generate("opener@example.com");
          const late = yield* generate("late@example.com");
          const { task } = yield* Task.open({ repo: REPO, title: "t", key: opener });
          yield* Task.close({ repo: REPO, task, key: opener });
          yield* claimAt(task, late, 0, 10_000_000_000);
          yield* Task.reopen({ repo: REPO, task, key: opener });
          return yield* Task.project(task);
        }),
      );
      assert.equal(outcome.claim, null);
      assert.equal(outcome.available, true);
    }),
  );

  it.effect("still lets a claim take a task whose lease had ended when it was made", () =>
    Effect.promise(async () => {
      const outcome = await scenario(
        Effect.gen(function* () {
          const opener = yield* generate("opener@example.com");
          const first = yield* generate("first@example.com");
          const second = yield* generate("second@example.com");
          const { task } = yield* Task.open({ repo: REPO, title: "t", key: opener });
          yield* claimAt(task, first, 0, 100);
          yield* claimAt(task, second, 150, 1000);
          return {
            state: yield* Task.project(task, at(200)),
            second: yield* fingerprint(second.publicKey),
          };
        }),
      );
      assert.equal(outcome.state.claim?.by, outcome.second);
    }),
  );
});
