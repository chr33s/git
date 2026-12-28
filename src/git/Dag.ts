/**
 * Walking an append-only commit DAG in an order every replica agrees on.
 *
 * Two of these exist — the trust log and each pull request's event history —
 * and they need exactly the same thing: every commit reachable from a head,
 * ordered so that a commit comes after everything it descends from. Writing
 * that twice would be writing the tie-break twice, and a tie-break that
 * differs between two folds is two hosts disagreeing about state.
 *
 * The order is deterministic, not canonical. Concurrent commits — neither an
 * ancestor of the other — have no true order, so they are sorted by oid.
 * Which arbitrary order hardly matters; that every replica picks the *same*
 * arbitrary one is the whole point.
 */
import { Effect } from "effect";

import { Invalid, type ObjectNotFound, type StorageFailure } from "./Error.ts";
import { Repository } from "./Repository.ts";
import type { Oid } from "./Store.ts";
import * as TraversalBudget from "./TraversalBudget.ts";

/** Each commit in the walked set, mapped to the parents it named. */
export type Parents = ReadonlyMap<Oid, ReadonlyArray<Oid>>;

/** Candidates with no other candidate descending from them, in input order. */
export const maximal = (parents: Parents, candidates: ReadonlyArray<Oid>): ReadonlyArray<Oid> => {
  // Walk the union once, including joins and noncandidate records. Keeping
  // only a running winner can revive an older answer after its successor
  // loses a concurrent tie: causality must eliminate candidates first.
  const ancestors = new Set<Oid>();
  const pending = candidates.flatMap((commit) => parents.get(commit) ?? []);
  while (pending.length > 0) {
    const commit = pending.pop()!;
    if (ancestors.has(commit)) continue;
    ancestors.add(commit);
    for (const parent of parents.get(commit) ?? []) pending.push(parent);
  }
  return candidates.filter((commit) => !ancestors.has(commit));
};

/**
 * Every commit reachable from `head`, stopping before `boundary`.
 *
 * The boundary is what keeps the trust log from walking into the repository's
 * source history: its first record's parent is the genesis commit, and
 * following that further would read every commit the repository has.
 */
export const reachable = Effect.fn("Dag.reachable")(function* (
  head: Oid,
  boundary?: Oid | null,
  /**
   * Whether a commit belongs to the history being walked.
   *
   * The other half of bounding. A named boundary commit stops a chain that
   * ends where you expect; this stops one that does not — a hub event whose
   * parent is a source commit, say, which would otherwise pull the entire
   * repository into a walk meant to cover one pull request.
   */
  belongs?: (commit: Oid) => Effect.Effect<boolean, ObjectNotFound | StorageFailure, Repository>,
  /**
   * How many commits this walk may read before giving up.
   *
   * Checked as the walk runs rather than against what it produced. A caller
   * that bounds the *result* has already paid for the whole history by the
   * time it can refuse it — which on the receive-pack path is the cost the
   * bound existed to refuse, taken anyway, once per push.
   */
  limit?: number,
) {
  const repository = yield* Repository;
  const budget = yield* TraversalBudget.current;
  yield* budget.spend(1);

  const parents = new Map<Oid, ReadonlyArray<Oid>>();
  /**
   * Commits `belongs` turned away, remembered.
   *
   * Answering the question again per in-edge is the same read twice, and —
   * because the answer was never recorded — those reads counted toward
   * nothing: one pushed commit listing a hundred thousand fabricated parents
   * cost a hundred thousand object reads without ever reaching the limit.
   */
  const outside = new Set<Oid>();
  const pending: Oid[] = [head];
  while (pending.length > 0) {
    const oid = pending.pop()!;
    if (parents.has(oid) || outside.has(oid) || oid === boundary) continue;
    // Before the work, and counting the work already refused. Checked after
    // `belongs`, the walk pays for every commit it declines to keep.
    if (limit !== undefined && parents.size + outside.size >= limit) {
      return yield* new Invalid({
        field: "history",
        reason: `this history reaches more than ${limit} commits`,
      });
    }
    if (belongs !== undefined && !(yield* belongs(oid))) {
      outside.add(oid);
      continue;
    }

    const commit = yield* repository.readHistoryCommit(oid);
    // Charge edges before queueing them, including repeated/outside parents.
    // Per-history ceilings alone do not bound a request walking many hub refs.
    yield* budget.spend(commit.parents.length);
    parents.set(oid, commit.parents);
    for (const parent of commit.parents) {
      if (parent !== boundary && !parents.has(parent)) pending.push(parent);
    }
  }
  return parents;
});

/**
 * Parents before children, ties broken by oid.
 *
 * Kahn's algorithm, with the ready set kept sorted rather than used as a
 * stack: taking whichever commit happened to finish last would make the order
 * depend on the shape of the walk instead of on the history.
 *
 * Parents outside the set are ignored, which is what makes a bounded walk
 * usable — the boundary commit is a parent nothing in the set contains.
 */
export const topological = (parents: Parents): ReadonlyArray<Oid> => {
  const remaining = new Map<Oid, number>();
  const children = new Map<Oid, Oid[]>();

  for (const [oid, named] of parents) {
    const inside = [...new Set(named)].filter((parent) => parents.has(parent));
    remaining.set(oid, inside.length);
    for (const parent of inside) {
      const list = children.get(parent) ?? [];
      list.push(oid);
      children.set(parent, list);
    }
  }

  // Min-heap for O(n log n) deterministic lexicographical tie-breaking.
  const heap: Oid[] = [];
  const push = (oid: Oid) => {
    heap.push(oid);
    let idx = heap.length - 1;
    while (idx > 0) {
      const parent = (idx - 1) >> 1;
      if (heap[parent]! <= heap[idx]!) break;
      const tmp = heap[parent]!;
      heap[parent] = heap[idx]!;
      heap[idx] = tmp;
      idx = parent;
    }
  };
  const pop = (): Oid => {
    const top = heap[0]!;
    const last = heap.pop()!;
    if (heap.length > 0) {
      heap[0] = last;
      let idx = 0;
      for (;;) {
        const left = idx * 2 + 1;
        const right = left + 1;
        let smallest = idx;
        if (left < heap.length && heap[left]! < heap[smallest]!) smallest = left;
        if (right < heap.length && heap[right]! < heap[smallest]!) smallest = right;
        if (smallest === idx) break;
        const tmp = heap[idx]!;
        heap[idx] = heap[smallest]!;
        heap[smallest] = tmp;
        idx = smallest;
      }
    }
    return top;
  };

  for (const [oid, count] of remaining) {
    if (count === 0) push(oid);
  }

  const ordered: Oid[] = [];
  while (heap.length > 0) {
    const oid = pop();
    ordered.push(oid);
    for (const child of children.get(oid) ?? []) {
      const count = remaining.get(child)! - 1;
      remaining.set(child, count);
      if (count === 0) push(child);
    }
  }
  return ordered;
};
