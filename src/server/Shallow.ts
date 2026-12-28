/** Receive-pack's default: existing shallow roots stay, new ones require refusal. */
import { Effect } from "effect";

import { Repository } from "../git/Repository.ts";
import type { Oid, RefUpdate } from "../git/Store.ts";

const MAX_SHALLOW_STEPS = 50_000;

/** Capture the receiver's history before the incoming pack can add objects. */
export const prepare = Effect.fn("Shallow.prepare")(function* (declared: ReadonlyArray<Oid>) {
  const repository = yield* Repository;
  const known = new Set((yield* repository.refs).map(([, oid]) => oid));
  const head = yield* repository.resolve("HEAD");
  if (head !== null) known.add(head);
  const roots = [...known];
  const shallowSet = yield* repository.shallow;
  for (const oid of shallowSet) known.add(oid);

  // Memoize commit/tag parents across both prepare and refusals so each commit
  // is read at most once per push.
  const parentMemo = new Map<Oid, ReadonlyArray<Oid>>();
  const parentsOf = Effect.fn("Shallow.parentsOf")(function* (oid: Oid) {
    const cached = parentMemo.get(oid);
    if (cached !== undefined) return cached;
    if (shallowSet.has(oid)) {
      const empty: ReadonlyArray<Oid> = [];
      parentMemo.set(oid, empty);
      return empty;
    }
    const parents = yield* repository.readCommit(oid).pipe(
      Effect.map((commit) =>
        commit.parents.length <= 1 ? commit.parents : [...new Set(commit.parents)],
      ),
      Effect.catchTag("ObjectNotFound", () =>
        repository.readTag(oid).pipe(
          Effect.map((tag): ReadonlyArray<Oid> => [tag.object]),
          Effect.catchTag("ObjectNotFound", () => Effect.succeed<ReadonlyArray<Oid>>([])),
        ),
      ),
    );
    parentMemo.set(oid, parents);
    return parents;
  });

  const required = new Set(declared.filter((oid) => !known.has(oid)));
  const unresolved = new Set<Oid>();
  for (const oid of required) {
    // Only commits (or tags) can ever appear in the commit-history walk;
    // ignore blobs/trees so an unreached blob cannot force a full history scan.
    const isCommitOrTag = yield* repository.readObject(oid).pipe(
      Effect.map((obj) => obj.type === "commit" || obj.type === "tag"),
      Effect.catchTag("ObjectNotFound", () => Effect.succeed(false)),
    );
    if (isCommitOrTag) unresolved.add(oid);
  }
  const pending = [...roots];
  const visited = new Set<Oid>();
  let steps = 0;
  while (pending.length > 0 && unresolved.size > 0 && steps++ < MAX_SHALLOW_STEPS) {
    const oid = pending.pop()!;
    if (visited.has(oid)) continue;
    visited.add(oid);
    known.add(oid);
    unresolved.delete(oid);
    required.delete(oid);
    for (const parent of yield* parentsOf(oid)) pending.push(parent);
  }

  return Effect.fn("Shallow.refusals")(function* (updates: ReadonlyArray<RefUpdate>) {
    const refused = new Set<string>();
    if (required.size === 0) return refused;
    // Cache verdict per commit across all updates in the push so a multi-ref
    // push never re-walks shared history.
    const verdict = new Map<Oid, boolean>();
    let totalSteps = 0;
    for (const update of updates) {
      if (update.value === null) continue;
      const walk = [update.value];
      const seen = new Set<Oid>();
      let needsNew = false;
      while (walk.length > 0) {
        if (++totalSteps > MAX_SHALLOW_STEPS) {
          needsNew = true;
          break;
        }
        const oid = walk.pop()!;
        if (required.has(oid)) {
          needsNew = true;
          break;
        }
        const memo = verdict.get(oid);
        if (memo === true) {
          needsNew = true;
          break;
        }
        if (memo === false || known.has(oid) || seen.has(oid)) continue;
        seen.add(oid);
        for (const parent of yield* parentsOf(oid)) walk.push(parent);
      }
      if (needsNew) {
        refused.add(update.name);
        verdict.set(update.value, true);
      } else {
        for (const oid of seen) verdict.set(oid, false);
      }
    }
    return refused;
  });
});
