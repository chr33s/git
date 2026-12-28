/**
 * This repository acting as a client of another — the server side of
 * `fetch`, `push` and `pull` against a named remote.
 *
 * Its own module rather than handler bodies in `Api.ts`: the API file is the
 * declaration of the HTTP surface, and this is the machinery behind three of
 * its endpoints. The split is also what keeps the layering readable — this
 * file is the one place the server reaches for the client transport
 * (`client/Fetch.ts`'s `requestPack`), and nothing in it knows about HTTP
 * schemas or routes.
 */
import { Effect, Stream } from "effect";

import { advertisement, neededShallow, requestPack } from "../client/Fetch.ts";
import { Invalid } from "../git/Error.ts";
import { Repository } from "../git/Repository.ts";
import type { Oid } from "../git/Store.ts";
import * as Auth from "./Auth.ts";
import { Remotes, validate as validateRemote } from "./Remotes.ts";

/**
 * The remote a request names: one this repository stores, credential
 * included, or a URL taken as it stands. A URL carries no credential — one in
 * a request body is one in an access log — so an authenticated remote is one
 * that has been registered.
 */
export const remoteFor = Effect.fn("Sync.remoteFor")(function* (payload: {
  readonly name?: string | undefined;
  readonly url?: string | undefined;
}) {
  const { name, url } = payload;
  if (name !== undefined && url !== undefined) {
    return yield* new Invalid({
      field: "remote",
      reason: "name a stored remote or give a url, not both",
    });
  }
  if (url !== undefined) {
    // `origin` is what git calls the remote you cloned from, and a URL used
    // without a stored name still has to track somewhere.
    const checked = yield* validateRemote({ name: "origin", url });
    return { name: checked.name, url: checked.url, credential: null };
  }
  if (name === undefined) {
    return yield* new Invalid({
      field: "remote",
      reason: "give a stored remote 'name' or a 'url'",
    });
  }

  const remotes = yield* Remotes;
  const stored = yield* remotes.get(name).pipe(Effect.catchTag("StorageFailure", Effect.die));
  if (stored === null) {
    return yield* new Invalid({ field: "name", reason: `unknown remote '${name}'` });
  }
  // Minted here rather than read straight off the row, when the registration
  // stored a key: what a hub-enabled destination accepts is a signature over
  // this request or a delegation good for a day, so a token written into a
  // registry authenticates until tomorrow and then stops.
  return {
    name: stored.name,
    url: stored.url,
    credential: (yield* Auth.present(stored)) ?? null,
  };
});

/** What `remoteFor` resolves to, and what every operation below acts on. */
export interface Target {
  readonly name: string;
  readonly url: string;
  /** What to present, already minted where the registration stored a key. */
  readonly credential: string | null;
}

/**
 * Which remote refs a request asked for. An entry is a full ref name
 * (`refs/heads/main`), its short form (`main`, `v1.0`), or a prefix with a
 * trailing `*`. Absent means every branch and tag the remote advertises.
 */
const selects = (filter: ReadonlyArray<string> | undefined, name: string): boolean => {
  if (filter === undefined) return true;
  const short = name.replace(/^refs\/(?:heads|tags)\//, "");
  return filter.some((entry) =>
    entry.endsWith("*") ? name.startsWith(entry.slice(0, -1)) : entry === name || entry === short,
  );
};

/**
 * Where a fetched ref lands. A branch becomes a remote-tracking ref, so a
 * fetch never moves a local branch — `pull` is the operation that does that,
 * and only once it can say the move is a fast-forward. A tag keeps its own
 * name, because a tag is not per-remote.
 */
const trackingOf = (remote: string, name: string): string =>
  name.startsWith("refs/heads/")
    ? `refs/remotes/${remote}/${name.slice("refs/heads/".length)}`
    : name;

/**
 * A fetch into this repository: advertisement, one pack, then the tracking
 * refs.
 *
 * `Client.fetchRepository` writes through an `ObjectStore` and `RefStore` it
 * is handed; this layer carries `Repository` and not the stores underneath
 * it, so the pack goes in through `Repository.unpack` — receive-pack's own
 * ingest, and the reason this can report how many objects arrived rather than
 * only which refs moved.
 *
 * Depth-limited fetches persist shallow boundaries after unpacking, before
 * publishing tracking refs. Later rounds declare those boundaries so the
 * remote knows which parent histories this repository actually has.
 */
export const fetchFrom = Effect.fn("Sync.fetchFrom")(function* (input: {
  readonly remote: string;
  readonly url: string;
  readonly credential: string | null;
  readonly refs?: ReadonlyArray<string> | undefined;
  readonly depth?: number | undefined;
  /**
   * Whether tag names may be written, default yes.
   *
   * A caller whose policy protects `refs/tags/*` still has tracking refs to
   * update — refusing the whole fetch for the half it may not do left such a
   * repository unable to replicate at all, which is a stronger rule than the
   * one the operator wrote.
   */
  readonly tags?: boolean | undefined;
}) {
  const repository = yield* Repository;
  const token = input.credential ?? undefined;

  if (input.depth !== undefined && (!Number.isInteger(input.depth) || input.depth < 1)) {
    return yield* new Invalid({
      field: "depth",
      reason: `depth must be a positive integer, not '${input.depth}'`,
    });
  }

  const remote = yield* advertisement(input.url, { token });
  const advertised = remote.refs;
  const local = new Map(yield* repository.refs);

  const wanted = advertised
    .filter(
      (ref) =>
        // `refs/tags/v1^{}` is the tag's target, not a ref to hold, and
        // `HEAD` is a symbolic ref this repository has one of already.
        !ref.name.endsWith("^{}") &&
        (ref.name.startsWith("refs/heads/") ||
          (input.tags !== false && ref.name.startsWith("refs/tags/"))) &&
        selects(input.refs, ref.name),
    )
    .map((ref) => ({ name: trackingOf(input.remote, ref.name), oid: ref.oid }))
    .filter(
      (ref) =>
        (input.depth !== undefined || local.get(ref.name) !== ref.oid) &&
        // A tag is a name that does not move: re-pointing one on a fetch
        // would rewrite what this repository has already published under it.
        !(ref.name.startsWith("refs/tags/") && local.has(ref.name)),
    );

  if (wanted.length === 0) return { refs: [], objects: 0, advertised };

  const wants: Array<Oid> = [];
  for (const oid of new Set(wanted.map((ref) => ref.oid))) {
    if (input.depth !== undefined || !(yield* repository.contains(oid))) wants.push(oid);
  }

  /** One negotiation round, unpacked. */
  const round = (haves: ReadonlyArray<Oid>) =>
    Effect.scoped(
      Effect.gen(function* () {
        const pack = yield* requestPack({
          // The shared client transport, not a local copy: its prelude reader is
          // the one that survives a server acknowledging more than one have
          // before the pack.
          url: remote.url,
          token: remote.token,
          wants,
          haves,
          depth: input.depth,
          shallow: [...(yield* repository.shallow)],
        });
        const unpacked = yield* repository.unpack(
          Stream.fromAsyncIterable(
            pack,
            (cause) => new Invalid({ field: "remote", reason: String(cause) }),
          ),
        );
        // Validate advertised shallow boundaries through `neededShallow` (only
        // commits whose parents are genuinely missing locally), and only accept
        // pack-response shallow/unshallow lines when depth was requested.
        const receivedSet = new Set<Oid>([...unpacked, ...wants]);
        const shallowCandidates =
          input.depth !== undefined
            ? [...remote.shallow, ...pack.shallow.filter((oid) => receivedSet.has(oid))]
            : remote.shallow;
        const validAdd = yield* neededShallow(shallowCandidates);
        const validRemove: Oid[] = [];
        if (input.depth !== undefined) {
          for (const oid of pack.unshallow) {
            const commit = yield* repository
              .readCommit(oid)
              .pipe(Effect.catchTag("ObjectNotFound", () => Effect.succeed(null)));
            if (commit === null) continue;
            const parentsPresent = yield* Effect.forEach(commit.parents, (p) =>
              repository.contains(p),
            );
            if (parentsPresent.every(Boolean)) validRemove.push(oid);
          }
        }
        yield* repository.updateShallow({ add: validAdd, remove: validRemove });
        return unpacked;
      }),
    );

  // Every wanted object is already here — a branch that was fetched under
  // another name, or a ref moved back to where it was. There is nothing to
  // ask for, and an empty `want` list is a request the server rejects.
  const arrived: Oid[] = [];
  if (wants.length > 0) {
    arrived.push(...(yield* round([...new Set(local.values())])));

    // Retry a remote's incomplete response without negotiation. Boundaries
    // are still declared in that round; this only drops the offered haves.
    const held = yield* Effect.forEach(wants, (oid) => repository.contains(oid));
    if (held.includes(false)) arrived.push(...(yield* round([])));
  }

  // Verify each fetched tip and its immediate tree exist before publishing
  // refs, so an incomplete pack from a remote cannot break clones.
  const publishable: typeof wanted = [];
  for (const ref of wanted) {
    if (!(yield* repository.contains(ref.oid))) continue;
    const obj = yield* repository
      .readObject(ref.oid)
      .pipe(Effect.catchTag("ObjectNotFound", () => Effect.succeed(null)));
    if (obj === null) continue;
    if (obj.type === "commit") {
      const commit = yield* repository
        .readCommit(ref.oid)
        .pipe(Effect.catchTag("ObjectNotFound", () => Effect.succeed(null)));
      if (commit === null || !(yield* repository.contains(commit.tree))) continue;
    }
    publishable.push(ref);
  }

  const refs = yield* Effect.forEach(publishable, (ref) =>
    repository
      // Selection and the existing-tag check used this snapshot. A writer
      // arriving during the download must not be overwritten by its stale view.
      .setRef({ name: ref.name, to: ref.oid, expected: local.get(ref.name) ?? null })
      .pipe(Effect.map((moved) => ({ name: moved.ref, oid: moved.oid, from: moved.previous }))),
  );

  return { refs, objects: arrived.length, advertised };
});

/**
 * Fetch, then move the local branch — but only when that move loses nothing.
 *
 * The outcomes are the point of the function: `created` and `fast-forward`
 * move the branch, `up-to-date` includes a remote that is merely *behind*
 * (moving the branch back would drop commits only this side has), and
 * `non-fast-forward` is reported rather than resolved. `/merge` and
 * `/rebase` are where a caller says which resolution it meant, and both can
 * start from `tracking`, which this pull has already moved — guessing here
 * would write a merge commit nobody asked for into a branch.
 */
export const pull = Effect.fn("Sync.pull")(function* (input: {
  readonly target: Target;
  readonly branch: string;
  readonly depth?: number | undefined;
}) {
  const repository = yield* Repository;

  // Same normalization the policy gate applied, checked for agreement:
  // stripping only a `refs/heads/` prefix meant `refs/tags/x` was *judged*
  // as `refs/tags/x` but *written* as `refs/heads/refs/tags/x`, letting a
  // `source.push` holder create a ref inside protected `refs/heads/*`
  // without the protected-branch rules seeing it. A pull moves a branch;
  // anything else is a request this cannot serve.
  const branch =
    input.branch === "HEAD" || input.branch.startsWith("refs/")
      ? input.branch
      : `refs/heads/${input.branch}`;
  if (!branch.startsWith("refs/heads/") || branch === "refs/heads/") {
    return yield* new Invalid({
      field: "branch",
      reason: `'${input.branch}' is not a branch; a pull moves refs/heads/*`,
    });
  }
  const short = branch.slice("refs/heads/".length);
  const tracking = `refs/remotes/${input.target.name}/${short}`;

  const fetched = yield* fetchFrom({
    remote: input.target.name,
    url: input.target.url,
    credential: input.target.credential,
    refs: [`refs/heads/${short}`],
    depth: input.depth,
    // Said rather than implied: `refs` already selects one branch, and the
    // policy gate above this reads the same fact off the call.
    tags: false,
  });

  // An unchanged branch and a deleted upstream both produce no ref update.
  // Use this fetch's advertisement: a surviving tracking ref cannot tell
  // whether the branch still exists on the remote.
  const to = fetched.advertised.find((ref) => ref.name === branch)?.oid ?? null;
  if (to === null) {
    return yield* new Invalid({
      field: "branch",
      reason: `remote has no branch '${short}'`,
    });
  }

  const from = yield* repository.resolve(branch);
  const outcome = { branch, tracking, from, to, objects: fetched.objects };

  if (from === null) {
    yield* repository.setRef({ name: branch, to, expected: null });
    return { kind: "created" as const, ...outcome };
  }
  if (from === to) return { kind: "up-to-date" as const, ...outcome };
  if (yield* repository.isAncestor(to, from)) {
    return { kind: "up-to-date" as const, ...outcome };
  }
  if (!(yield* repository.isAncestor(from, to))) {
    return { kind: "non-fast-forward" as const, ...outcome };
  }

  // A compare-and-swap, because the fetch above was not instantaneous and
  // this branch is one a push can move.
  yield* repository.setRef({ name: branch, to, expected: from });
  return { kind: "fast-forward" as const, ...outcome };
});
