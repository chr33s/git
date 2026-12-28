/**
 * A pull request's events folded into its current state.
 *
 * The events are the truth and this is a derivation, so it is disposable: any
 * replica holding the same events reaches the same state, and a cache of it
 * can be thrown away without losing anything.
 *
 * Two things make that "same state" claim hold rather than merely sound good.
 * The walk is deterministic (`git/Dag.ts`), and where determinism is not
 * enough — two authors updating the head at the same time, neither having seen
 * the other — the tie is broken by the greater event id. UUIDv7 makes that
 * approximately "the later one" while staying a pure function of the events,
 * which a timestamp comparison could never be.
 *
 * Verification happens here too. An event only counts if its signer was
 * authorized *when they made it*, which is why every event carries the trust
 * head it was written against: a review signed before its author could see
 * their own revocation is still a review this repository authorized, and one
 * signed afterwards is not. Events that fail are kept in `rejected` rather
 * than dropped — "why is my approval not counting?" is the first question
 * anybody asks.
 */
import { Effect, Exit } from "effect";

import type { Fingerprint } from "../crypto/SshSignature.ts";
import * as Dag from "../git/Dag.ts";
import type {
  Invalid,
  ObjectNotFound,
  RequestLimitExceeded,
  StorageFailure,
} from "../git/Error.ts";
import type { Oid } from "../git/Store.ts";
import { permits } from "../trust/Certificate.ts";
import type { Genesis } from "../trust/Genesis.ts";
import * as Principal from "../trust/Principal.ts";
import type { PrincipalId } from "../trust/Principal.ts";
import type { Projection as TrustProjection } from "../trust/Projection.ts";
import * as Log from "../trust/Log.ts";
import * as Verify from "../trust/Verify.ts";
import * as Event from "./Event.ts";

export interface Review {
  readonly id: string;
  readonly author: Fingerprint;
  /** Stable identity behind `author`, when membership resolved through one. */
  readonly principal: PrincipalId | null;
  /**
   * Every principal `author` speaks for, whichever route admitted them.
   *
   * `principal` answers "which identity authorized this review", and that is
   * the wrong question for self-approval: a person holding both a direct key
   * here and a principal enrolled elsewhere authorizes by whichever route
   * `Verify.authorize` reaches first, which is not the same as which human
   * signed. Counting only `principal` let that person open through one route
   * and approve through the other, twice over — once in each direction.
   */
  readonly claims: ReadonlyArray<PrincipalId>;
  /** True when identity resolution was unavailable and claims could not be verified. */
  readonly claimsUnknown?: boolean;
  /** The exact revision reviewed. An approval is of a revision, never of a PR. */
  readonly head: Oid;
  /** The branch it was reviewed *for*; retargeting the pull request stales it. */
  readonly base: string;
  /** The event commit, which is how its place in the history is known. */
  readonly commit: Oid;
  readonly decision: "approve" | "reject" | "comment";
  readonly body: string;
  readonly at: Date;
  readonly dismissed: boolean;
  /**
   * Whether the revision reviewed is still the one proposed.
   *
   * A stale approval is not an invalid one — it remains a true statement about
   * the revision it named, for the branch it named it for — so it is marked
   * rather than removed, and the merge policy is what decides that stale
   * approvals do not count.
   */
  readonly stale: boolean;
}

export interface Comment {
  readonly id: string;
  readonly author: Fingerprint;
  readonly body: string;
  readonly at: Date;
}

export interface Thread {
  readonly id: string;
  /** The event commit, which is how a duplicate claim on its id is settled. */
  readonly commit: Oid;
  readonly path: string | null;
  readonly side: "old" | "new" | null;
  readonly line: number | null;
  readonly head: Oid | null;
  readonly resolved: boolean;
  readonly comments: ReadonlyArray<Comment>;
}

export interface Check {
  readonly name: string;
  readonly provider: string;
  readonly head: Oid;
  readonly status: "started" | "success" | "failure" | "neutral";
  readonly url: string | null;
  readonly at: Date;
  readonly author: Fingerprint;
}

export interface Rejected {
  readonly commit: Oid;
  readonly reason: string;
}

export interface PullRequest {
  readonly id: string;
  readonly title: string;
  readonly description: string;
  readonly base: string;
  /** Derived from the event history; there is no mutable head ref. */
  readonly head: Oid | null;
  readonly state: "open" | "closed" | "merged";
  readonly author: Fingerprint | null;
  readonly mergeCommit: Oid | null;
  readonly reviews: ReadonlyArray<Review>;
  readonly threads: ReadonlyArray<Thread>;
  readonly checks: ReadonlyArray<Check>;
  /**
   * Which commits claimed each event id, among the events that counted.
   *
   * Exposed because a caller naming an id — `redact` is the one — has to
   * resolve it exactly as the fold does. Resolving it independently, over the
   * raw walk, meant a rejected event could be picked as the target while the
   * projection redacted a different one.
   */
  readonly claims: ReadonlyMap<string, ReadonlyArray<Oid>>;
  /**
   * Everybody who proposed this pull request or a revision of it.
   *
   * `author` alone is not enough to exclude self-approval: a contested opening
   * deliberately establishes no author, and an approval from either claimant
   * is still somebody approving their own proposal. Nor is "everybody who
   * opened it": whoever moved the head proposed the revision under review, and
   * approving your own revision is the thing review exists to be independent
   * of, whichever event you used to propose it.
   */
  readonly openers: ReadonlySet<Fingerprint>;
  /** Stable identities that proposed a revision, across all of their devices. */
  readonly openerPrincipals: ReadonlySet<PrincipalId>;
  /**
   * The commits whose payloads a valid tombstone reached.
   *
   * Commits rather than event ids, because an id is scoped to its author here
   * and a bare one can be claimed twice; a commit names exactly one event, so
   * a consumer deleting blobs cannot be aimed at somebody else's.
   */
  readonly redacted: ReadonlySet<Oid>;
  readonly rejected: ReadonlyArray<Rejected>;
  readonly at: Date;
}

/**
 * Which accepted event supplies a causally ordered value.
 *
 * Remove superseded events before comparing concurrent IDs. A running winner
 * loses the information that a discarded event superseded another: with clock
 * rollback, that older event can incorrectly defeat a concurrent candidate.
 */
const causalWinner = <A extends { readonly commit: Oid; readonly id: string }>(
  candidates: ReadonlyArray<A>,
  parents: Dag.Parents,
): A | null => {
  const maximal = new Set(
    Dag.maximal(
      parents,
      candidates.map((candidate) => candidate.commit),
    ),
  );
  let winner: A | null = null;
  for (const candidate of candidates) {
    if (maximal.has(candidate.commit) && (winner === null || candidate.id > winner.id)) {
      winner = candidate;
    }
  }
  return winner;
};

/** One commit's ancestors: asked about one, or walked through. */
interface Ancestors {
  readonly has: (commit: Oid) => boolean;
  readonly [Symbol.iterator]: () => Iterator<Oid>;
}

/**
 * Ancestor sets for every commit in the walked history.
 *
 * Built in topological order so each commit's set is the union of its parents'
 * — the parents are already done — and held as bits rather than as sets of
 * oids. The relation is quadratic whatever the representation, and this fold
 * runs synchronously on the receive-pack path inside a worker with a fixed
 * memory ceiling: a `Set` of forty-character oids costs tens of bytes per
 * entry, so a pull request of a few thousand events was hundreds of megabytes
 * and the push died rather than being refused. One bit per pair is 512 bytes
 * per commit at `Event.MAX_EVENTS`, which is what makes the ceiling a bound
 * this can actually be held to.
 */
const ancestorSets = (
  parents: Dag.Parents,
  ordered: ReadonlyArray<Oid>,
): ReadonlyMap<Oid, Ancestors> => {
  const index = new Map<Oid, number>();
  for (const [at, oid] of ordered.entries()) index.set(oid, at);

  const words = Math.max(1, Math.ceil(ordered.length / 32));
  const bits = new Uint32Array(ordered.length * words);
  const held = (base: number, at: number): boolean =>
    ((bits[base + (at >>> 5)] ?? 0) & (1 << (at & 31))) !== 0;

  const sets = new Map<Oid, Ancestors>();
  for (const [at, oid] of ordered.entries()) {
    const base = at * words;
    for (const parent of parents.get(oid) ?? []) {
      // A parent outside the walk is the boundary, and has no row to union.
      const from = index.get(parent);
      if (from === undefined) continue;
      bits[base + (from >>> 5)] = (bits[base + (from >>> 5)] ?? 0) | (1 << (from & 31));
      for (let word = 0; word < words; word++) {
        bits[base + word] = (bits[base + word] ?? 0) | (bits[from * words + word] ?? 0);
      }
    }
    sets.set(oid, {
      has: (commit) => {
        const found = index.get(commit);
        return found !== undefined && held(base, found);
      },
      *[Symbol.iterator]() {
        for (const [older, candidate] of ordered.entries()) {
          if (held(base, older)) yield candidate;
        }
      },
    });
  }
  return sets;
};

/** Which event opened a pull request, and whether anything competes to be it. */
interface Opening {
  readonly commit: Oid | null;
  readonly contested: boolean;
}

/**
 * An entry's key: its author and the id they chose.
 *
 * Composite because an id alone is chosen by whoever writes the event, so a
 * map keyed by it is a map any author can overwrite another author's entry in.
 * The `\0` cannot occur in a fingerprint or a UUID, so the two halves cannot
 * be made to run together.
 */
const keyOf = (signer: Fingerprint, id: string): string => `${signer}\u0000${id}`;

/**
 * The one entry an event id names, or nothing when it names none or several.
 *
 * Cross-references — a reply's thread, a dismissal's review, a tombstone's
 * target — are written as bare ids, because the author of the reference knows
 * the id and not who will have claimed it. Where two authors claim one id the
 * reference answers to neither: guessing would let a second claimant capture
 * the first one's replies, which is the eviction this keying exists to stop,
 * wearing another shape.
 */
const byEventId = <A extends { readonly id: string; readonly commit: Oid }>(
  entries: ReadonlyMap<string, A>,
  id: string,
  ancestors: ReadonlyMap<Oid, Ancestors>,
): { readonly key: string; readonly value: A } | "ambiguous" | null => {
  const claimants: Array<{ readonly key: string; readonly value: A }> = [];
  for (const [key, value] of entries) {
    if (value.id === id) claimants.push({ key, value });
  }
  if (claimants.length <= 1) return claimants[0] ?? null;

  // Two claimants is not a tie to refuse: whichever came first is the one the
  // references were written about, and "first" here is descent, which nobody
  // can grind. An append to a hub ref is written onto its head, and a push may
  // not graft a beginning beside it — so a later duplicate descends from the
  // original, and the original is an ancestor of every other claim.
  //
  // Refused outright, as this did, any `hub.comment` holder could re-use a
  // thread's id and leave every later `comment.resolved` for it rejected for
  // good, on a ref that only grows: a branch requiring resolved threads could
  // never be satisfied again.
  const first = claimants.filter((claimant) =>
    claimants.every(
      (other) =>
        other.value.commit === claimant.value.commit ||
        ancestors.get(other.value.commit)?.has(claimant.value.commit) === true,
    ),
  );
  return first.length === 1 ? first[0]! : "ambiguous";
};

/**
 * The trust head an event recorded, as an oid.
 *
 * SAFETY: `Event.validate` refuses a `trustHead` that is not forty lowercase
 * hex characters, and both callers below run it first and skip the event when
 * it fails. The claim this replaces — that a value which is not an oid "simply
 * fails to resolve" — was false and load-bearing: the walk *names an object*
 * with it, and a name is joined into a path, so a signer-chosen `../HEAD` left
 * the objects directory. The store refuses that too now; this is the half that
 * keeps the event from being read as authorized against anything at all.
 */
const trustHeadOf = (value: string | null): Oid | null => value as Oid | null;

/**
 * One walk of the trust log, shared by everything that asks about it.
 *
 * "Is this trust-log commit at least as new as that one?", memoised per fold.
 * `Log.ancestry` walks the log — a `readCommit` and a `findPath` per commit —
 * and the monotonicity check below asks about the same few heads over and
 * over, once per ancestor per event, on the write path. The answers are a pure
 * function of the log, which does not move while a projection is being built,
 * so one walk per distinct head is all that is ever needed.
 *
 * Exported because the audit path needs it for the reason a fold does:
 * `Verify.authorize` walks the whole log per call unless it is handed a memo,
 * so judging a session's records one at a time was O(records × trust log). The
 * log does not move while a projection or an audit is being built, which is
 * what makes one memo per command sound.
 */
export const trustReach = () => {
  const walked = new Map<
    Oid,
    Exit.Exit<ReadonlySet<Oid>, Invalid | ObjectNotFound | RequestLimitExceeded | StorageFailure>
  >();

  /**
   * The memo itself, which `Verify.authorize` takes so it walks the log once too.
   *
   * The *outcome* is remembered, not the answer: recording only success left
   * the one head worth remembering — the one whose ancestry this host refuses
   * to walk — walked again from scratch on every ask, several times per event
   * and once per event per fold, each ask reading the whole ceiling before
   * refusing. A chain of empty-tree commits one commit past the ceiling costs
   * one push to write and nothing to reference, so nothing that inspects refs
   * ever sees it; naming it as the trust head of one event then charged every
   * later protected-branch push, collection and deepening fetch millions of
   * synchronous object reads. Sound for the same reason remembering the
   * successes is: the log does not move while a projection is being built.
   */
  const ancestry: Verify.Ancestry = Effect.fnUntraced(function* (head: Oid) {
    const known = walked.get(head);
    if (known !== undefined) return yield* known;
    const outcome = yield* Effect.exit(Log.ancestry(head));
    walked.set(head, outcome);
    return yield* outcome;
  });

  /**
   * `null` — an event that recorded no trust head — reaches everything, which
   * is the same conservative reading `Verify.reaches` gives it: an author who
   * cannot show what they had seen is treated as having seen everything, and
   * here that means they cannot be behind their own ancestors either.
   */
  const reaches = Effect.fnUntraced(function* (head: Oid | null, target: Oid) {
    if (head === null || head === target) return true;
    // An ancestry this host will not walk is refused rather than answered
    // empty, and that refusal must not take the fold down with it. One commit
    // with an empty tree and enough fabricated parents to pass the log's
    // ceiling, named as an event's trust head by anybody holding
    // `hub.comment`, would otherwise make this pull request unfoldable for
    // good — and a pull request the boundary cannot fold is a protected
    // branch that can never be pushed again, on a ref the event cannot be
    // removed from.
    //
    // "Reaches nothing" is the conservative answer *here*, where the question
    // is whether an event's head is at least as new as its ancestors': an
    // event that cannot show it is behind the floor is read as behind it, and
    // held to the floor. That is the opposite of `Verify.reaches`, which asks
    // whether a revocation is visible, and it is why each catches for itself.
    return yield* ancestry(head).pipe(
      Effect.map((seen) => seen.has(target)),
      Effect.catchTag("Invalid", () => Effect.succeed(false)),
    );
  });

  /**
   * "Is this a trust-log commit at all?", memoised for the same reason.
   *
   * Asked once per accepted event, about the same handful of heads, and a
   * head cannot move while a projection is being built.
   */
  const held = new Map<Oid, boolean>();
  const contains = Effect.fnUntraced(function* (commit: Oid) {
    const known = held.get(commit) ?? (yield* Log.contains(commit));
    held.set(commit, known);
    return known;
  });

  return { ancestry, contains, reaches };
};

/**
 * Whether a key holds `hub.redact` right now.
 *
 * Asked against the *live* projection, which is a fact both hosts fold
 * identically — the set the first pass reads as absent has to be built before
 * any per-event capability check, since that is what makes two hosts agree
 * about which payloads they can still read at all.
 *
 * Membership alone was not enough. A skipped event drops out of `heads`, so a
 * member could push decoy tombstones naming events that had named late trust
 * heads, lower the floor for the *next* tombstone, and have one signed under a
 * stale head accepted — which is how a `hub.redact` that had been narrowed
 * away would come back. Asking for the capability makes the decoys cost the
 * very thing they were being used to recover.
 */
const holdsRedact = (trust: TrustProjection, signer: Fingerprint): boolean => {
  const member = trust.members.get(signer) ?? trust.former.get(signer);
  // *Ever* held, over the whole grant history, not "holds now". This set has to
  // be monotone: once a tombstone names a target, some host may already have
  // deleted the payload, and an answer that later shrinks leaves that host
  // folding a history no replica agrees with — the divergence the two passes
  // exist to remove. Membership and grant history only ever grow, so asking
  // them is safe; asking the live capability was not.
  return (
    member !== undefined &&
    member.history.some((grant) => permits(grant.capabilities, "hub.redact"))
  );
};

/**
 * Fold one pull request.
 *
 * `trust` is passed in rather than read here so that a caller projecting fifty
 * pull requests folds the membership log once.
 *
 * Two passes when — and only when — something has been redacted, because what a
 * tombstone removes has to be decided *before* the events are folded and the
 * decision is itself a fold: a tombstone counts only if its signer held
 * `hub.redact` and was authorized when they signed it. The first pass answers
 * that question and the second folds with the answer in hand.
 *
 * The first pass reads as absent every commit *named* by any tombstone
 * payload, authorized or not. That superset is what makes the two passes agree
 * across replicas: the host that performed the redaction no longer has those
 * payloads and would otherwise fold fewer events than a replica that does,
 * reaching a different verdict about which tombstones counted. Tombstones
 * themselves are never redactable, so every replica sees the same names.
 */
export const project = Effect.fn("hub.Projection.project")(function* (
  genesis: Genesis,
  trust: TrustProjection,
  pr: string,
  evaluatedAt: Date = new Date(),
) {
  const walked = yield* Event.entries(pr);
  const byCommit = new Map(walked.events.map((entry) => [entry.commit, entry]));

  const named = new Set<Oid>();
  for (const entry of walked.events) {
    if (entry.payload?.type !== "event.redacted") continue;
    // A pull request's own tombstones, and nothing else. Left out, an event
    // that named another pull request took a commit out of *this* fold.
    if (entry.payload.pr !== pr) continue;
    const target = Event.unqualify(entry.payload.targetCommit);
    if (target === null) continue;
    // And never a tombstone. The fold refuses to *honour* a tombstone over a
    // tombstone — a redaction that removed the record of a removal would put
    // its own target's blob back in circulation — but this list is built
    // before any signature is checked, so an unauthorized event naming a valid
    // tombstone was enough to have the valid one read as absent in the first
    // pass. It then reported nothing redacted at all: `gc` re-protected the
    // payload the operator believed was gone, and on the host that had already
    // deleted its loose copy the fetch retry got an empty exclusion set and
    // every clone of the repository failed. Any member who can append a hub
    // event could undo somebody else's authorized `hub.redact` this way.
    if (byCommit.get(target)?.payload?.type === "event.redacted") continue;
    // Signed by somebody this repository knows. The set has to be built before
    // any capability is checked — that is what makes two hosts agree about
    // which payloads they can still read — but "anybody who can append a hub
    // event" is too wide a door: a skipped event drops out of `heads`, so
    // naming a handful of them lowers the trust floor for the *next* tombstone
    // and lets one signed against a stale head through, which is how a
    // narrowed `hub.redact` would come back. Membership is a fact both hosts
    // fold identically, so requiring it costs nothing in agreement.
    const signers = yield* Verify.signers(entry.bytes, entry.signatures);
    if (!signers.some((signer) => holdsRedact(trust, signer))) continue;
    named.add(target);
  }
  if (named.size === 0) return yield* fold(genesis, trust, pr, walked, named, evaluatedAt);

  const claimed = yield* fold(genesis, trust, pr, walked, named, evaluatedAt);
  const settled = yield* fold(genesis, trust, pr, walked, claimed.redacted, evaluatedAt);
  // The set that governed the second pass, not the one the second pass
  // recomputed: what `gc` deletes and what the fold read as absent have to be
  // the same set, or the next fold reads something this one did not.
  return { ...settled, redacted: claimed.redacted } satisfies PullRequest;
});

const fold = Effect.fn("hub.Projection.fold")(function* (
  genesis: Genesis,
  trust: TrustProjection,
  pr: string,
  walked: Event.Walked,
  /**
   * Events this fold must read as absent.
   *
   * A redaction removes an event's payload from the repository that performed
   * it, so *that* host folds the event as absent while every replica still
   * holding the blob folds it in full. Two hosts then reach different verdicts
   * about the same push — a redacted approval counting on one and not the
   * other — and the disagreement lands on the policy boundary. So absence is
   * decided by the tombstone rather than by whether the bytes are still here,
   * and this is that decision, handed in.
   */
  skip: ReadonlySet<Oid>,
  evaluatedAt: Date,
) {
  const { events, parents } = walked;
  /** Events by commit, since a tombstone resolves its target by one. */
  const byCommit = new Map(events.map((entry) => [entry.commit, entry]));
  const rejected: Rejected[] = [];

  /**
   * Which commit holds each event id, once it has earned the claim.
   *
   * Two commits claiming one id is a forgery or a corrupt replica, and the
   * question is which one to believe. Deciding it in `Event.entries` — before
   * any signature was checked — meant deciding it by commit order, whose
   * tie-break is the oid, which anybody who can write a hub ref can grind: a
   * member holding only `hub.comment` could re-use an approval's id, sort
   * first, and push the real approval out of the projection, taking a merge's
   * required approval with it.
   *
   * So the claim is recorded below, after `validate` and `authorize` have both
   * passed. An impostor without the capability the event type needs is refused
   * on its own merits and never reaches the map, and a second claim from
   * somebody who *does* hold it is refused as the duplicate it is.
   */
  const claimed = new Map<string, Oid>();

  // Ancestry over the *whole* DAG, join commits and all. Building it from the
  // payload-carrying events alone would cut every chain at the join where two
  // concurrent histories met, and causal selection would fall back to comparing
  // ids for events that are genuinely ordered.
  const ancestors = ancestorSets(parents, walked.ordered);
  const { ancestry, contains: inTrustLog, reaches: reachesTrust } = trustReach();

  /**
   * The opening event, and whether anything is competing to be it.
   *
   * Every honest event in a pull request descends from its `pr.opened`: the
   * ref starts there and each append parents on the current head, joins
   * keeping both sides. A forgery cannot arrange that — it would have to be an
   * ancestor of commits that already exist — so where the history has any
   * depth at all, the genuine opening is the one the rest descends from.
   *
   * Where it has none, the two are structurally identical: a pull request
   * whose only event is its opening, plus a parentless impostor and a join,
   * offers nothing to tell them apart, and any deterministic tie-break is one
   * an attacker can grind. So a contested opening does not establish an
   * author at all, and every author-gated action then needs `hub.merge`. The
   * attacker gains nothing — they still cannot close the pull request or free
   * the branch behind it — and a `hub.merge` holder can still settle it.
   */
  /**
   * Everybody who has claimed to have opened this pull request.
   *
   * Usually one. More than one means the opening is contested, and an
   * approval from *any* claimant is still self-approval — so the exclusion
   * cannot be keyed on the single `author` a contested opening declines to
   * establish.
   */
  const openers = new Set<Fingerprint>();
  const openerPrincipals = new Set<PrincipalId>();

  /**
   * Every principal this opener speaks for, whichever route admitted them.
   *
   * `Verify.authorize` tries direct-key membership first and returns on the
   * first success, so it answers with an `identity` only when the stable
   * principal *is* what granted membership. Reading `openerPrincipals` from
   * that alone meant a person who holds both routes — a direct key here and a
   * principal whose devices are enrolled elsewhere — opened as a bare
   * fingerprint, then approved from a second device whose principal nothing
   * had recorded, and cleared their own review bar. Which of their keys signed
   * which event is not the question `approvals` is asking.
   */
  const principalsOf = Effect.fnUntraced(function* (authorized: {
    readonly principal: { readonly fingerprint: Fingerprint };
    readonly identity?: { readonly principal: PrincipalId };
  }) {
    if (authorized.identity !== undefined) {
      return { principals: [authorized.identity.principal], unavailable: false };
    }
    // `includeFormer`, because an opener whose device was rotated after they
    // opened is the same human as the one now approving.
    const resolved = yield* Principal.resolveKeyCandidates({
      projection: trust,
      signer: authorized.principal.fingerprint,
      includeFormer: true,
    });
    return {
      principals: resolved.matches.map((match) => match.grant.principal),
      unavailable: resolved.unavailable,
    };
  });

  /** Which members signed each event, for the contested-opening ranking. */
  const members = new Map<Oid, ReadonlySet<Fingerprint>>();

  /** What the opening pass decided about each `pr.opened`, so the loop agrees. */
  const settled = new Map<Oid, Verify.Authorization>();

  const opening = yield* Effect.gen(function* () {
    // Only openings that would actually be *accepted* compete. Computed over
    // the raw walk, an unsigned second `pr.opened` — pushable by any
    // `source.push` holder — contested the genuine one, and a contested
    // opening establishes no author: which locked the real author out of
    // their own pull request and, worse, re-enabled self-approval, since
    // `approvals` can only exclude an author it knows.
    const candidates: Oid[] = [];
    for (const entry of events) {
      if (entry.payload?.type !== "pr.opened") continue;
      // Redaction decides absence here too. Left out, an opening's author —
      // and with it every approval `approvals` excludes as self-approval — was
      // decided by whether the payload bytes were still present, so the host
      // that performed a redaction and a replica that has not yet reached it
      // gave opposite verdicts on the same protected-branch push. That is the
      // divergence the two-pass fold exists to remove.
      if (skip.has(entry.commit)) continue;
      const payload = entry.payload;
      if (payload.pr !== pr) continue;

      const valid = yield* Event.validate(payload, genesis.repoId).pipe(
        Effect.as(true),
        Effect.catchTag("Invalid", () => Effect.succeed(false)),
      );
      if (!valid) continue;

      const authorized = yield* Verify.authorize({
        projection: trust,
        evaluatedAt,
        bytes: entry.bytes,
        signatures: entry.signatures,
        capability: Event.capabilityFor(payload),
        made: { at: new Date(payload.issuedAt), trustHead: trustHeadOf(payload.trustHead) },
        seen: ancestry,
        contains: inTrustLog,
      });
      // Recorded, refusal and all: this pass is what the loop below uses for
      // every `pr.opened`, rather than asking again. Asked twice, the two
      // asked *different questions* — this one against the head the event
      // declares, the loop against the floor its ancestors raised it to — so
      // an opening could win the descent here and be refused there, leaving
      // the pull request with the winner it could not read a `base` from and
      // the branch behind it unpushable.
      settled.set(entry.commit, authorized);
      if (authorized.ok) {
        candidates.push(entry.commit);
        openers.add(authorized.principal.fingerprint);
        for (const principal of (yield* principalsOf(authorized)).principals) {
          openerPrincipals.add(principal);
        }
      }
    }

    if (candidates.length <= 1) {
      return { commit: candidates[0] ?? null, contested: false } satisfies Opening;
    }

    // Who signed each event, memoised across candidates, and only members: a
    // fresh key costs nothing to generate, so counting *distinct signers* only
    // means anything if the keys have to be ones this repository granted.
    const signersOf = Effect.fnUntraced(function* (entry: (typeof events)[number]) {
      const cached = members.get(entry.commit);
      if (cached !== undefined) return cached;
      const found = new Set<Fingerprint>();
      for (const signer of yield* Verify.signers(entry.bytes, entry.signatures)) {
        if (trust.members.has(signer) || trust.former.has(signer)) found.add(signer);
      }
      members.set(entry.commit, found);
      return found;
    });

    /**
     * How much of the pull request stands behind an opening.
     *
     * Raw descendant count is manufactured, not earned: a forger grafts their
     * own opening and chains commits under it, and — since the count was taken
     * over the walked DAG rather than over events — the commits did not even
     * have to carry a payload. Winning handed them `base`, and a pull request
     * whose base no longer names its branch is one `Policy.protectedBranch`
     * skips, which freezes the branch behind an approved change.
     *
     * Counted over *events*, weighted by how many distinct members made them.
     * Every honest event in a pull request descends from its genuine opening,
     * and they come from the people taking part; a graft descends only from
     * what its author wrote, so displacing a real conversation costs one
     * member key per participant rather than one commit per event.
     */
    const ranks = new Map<Oid, readonly [number, number, Oid]>();
    const rank = Effect.fnUntraced(function* (commit: Oid) {
      // Memoised: the contest check below asks again about candidates the
      // winner loop has already ranked, and each ask is a pass over every
      // event with a signature verification per member — on the synchronous
      // receive-pack path.
      const known = ranks.get(commit);
      if (known !== undefined) return known;
      const signers = new Set<Fingerprint>();
      let count = 0;
      for (const entry of events) {
        // `skip`, not "the payload is missing". Filtered on the bytes, the
        // host that performed a redaction counted one event fewer than a
        // replica that still holds the blob — and with a contested opening
        // that flips which `pr.opened` wins, so the two disagree about `base`
        // and about the protected-branch push it is the route to.
        if (entry.commit === commit || entry.payload === null || skip.has(entry.commit)) continue;
        if (ancestors.get(entry.commit)?.has(commit) !== true) continue;
        count++;
        for (const signer of yield* signersOf(entry)) signers.add(signer);
      }
      const found = [signers.size, count, commit] as const;
      ranks.set(commit, found);
      return found;
    });

    let best = yield* rank(candidates[0]!);
    for (const commit of candidates.slice(1)) {
      const candidate = yield* rank(commit);
      const better =
        candidate[0] !== best[0]
          ? candidate[0] > best[0]
          : candidate[1] !== best[1]
            ? candidate[1] > best[1]
            : candidate[2] < best[2];
      if (better) best = candidate;
    }

    // A *legitimate* second opening — the author retargeting their own pull
    // request — descends from the first. One that does not is a competing
    // claim to have started it, but only a claim that the ranking could not
    // separate: a parentless forgery with nothing behind it loses on both
    // counts, and treating it as a contest let anyone holding `hub.create-pr`
    // strip the winner of its authorship — and with it the self-approval
    // exclusion — by pushing one commit at a pull request they have no part
    // in. It is contested when it is genuinely tied.
    let contested = false;
    for (const commit of candidates) {
      if (commit === best[2] || ancestors.get(commit)?.has(best[2]) === true) continue;
      const candidate = yield* rank(commit);
      if (candidate[0] === best[0] && candidate[1] === best[1]) contested = true;
    }
    return { commit: best[2], contested } satisfies Opening;
  });

  /** Accepted content revisions, settled together after the fold. */
  const openings: Array<{
    readonly commit: Oid;
    readonly id: string;
    readonly title: string;
    readonly description: string;
    readonly base: string;
  }> = [];
  let state: PullRequest["state"] = "open";
  let author: Fingerprint | null = null;
  let mergeCommit: Oid | null = null;
  let at = new Date(0);
  const headSetters: Array<{ readonly commit: Oid; readonly id: string; readonly head: Oid }> = [];
  /** Every revision an accepted event proposed, which is what a merge may name. */
  const proposed = new Set<Oid>();
  /** The events a merge rests on, for the settlement that ignores expiry. */
  const establishing: Array<{
    readonly commit: Oid;
    readonly type: "pr.opened" | "pr.updated" | "pr.merged";
    readonly head: Oid | null;
    readonly landed: Oid | null;
    readonly id: string;
    readonly verdict: () => ReturnType<typeof Verify.authorize>;
    readonly merger: () => ReturnType<typeof Verify.authorize>;
  }> = [];
  /** Merges, settled after the loop; see the `pr.merged` case. */
  const merges: Array<{
    readonly commit: Oid;
    readonly head: Oid | null;
    readonly landed: Oid | null;
    /** What it claimed, so a refusal below can give the id back; see `already`. */
    readonly mine: string;
    readonly id: string;
  }> = [];
  const reviews = new Map<string, Review>();
  const dismissed = new Set<string>();
  const threads = new Map<string, Thread>();
  const checks = new Map<string, Check>();
  /**
   * Every accepted close and reopen, settled by §16's rule after the loop.
   *
   * Applied in fold order, a close and a reopen that were concurrent were
   * decided by commit oid — which anybody holding the authority can grind —
   * rather than by the greatest event id among the causally latest, which is
   * what decides every other concurrent value here (formal/hub, `close`).
   */
  const stateSetters: Array<{
    readonly commit: Oid;
    readonly id: string;
    readonly state: "open" | "closed";
  }> = [];
  /** Accepted results per check slot, settled the same way after the loop. */
  const checkEvents = new Map<
    string,
    Array<{ readonly commit: Oid; readonly id: string; readonly check: Check }>
  >();
  /**
   * The *commits* a tombstone reached, not the ids it named.
   *
   * Ids are scoped to their author everywhere else in this fold, and a
   * tombstone that resolved by bare id would walk straight around that: a
   * member holding only `hub.comment` could post a comment re-using an
   * approval's id, redact their own comment, and take the approval's payload
   * with it — the blob deleted, the event unreadable, the approval gone. A
   * commit names exactly one event, so this is the one spelling that cannot
   * be aimed at somebody else's.
   */
  const redacted = new Set<Oid>();

  /** Bare id to the commits claiming it, for resolving a tombstone's target. */
  const byId = new Map<string, Oid[]>();

  /** The trust head each accepted event named, for the monotonicity check. */
  const heads = new Map<Oid, Oid>();

  /**
   * The newest trust head any accepted ancestor of this commit named.
   *
   * "Newest" among a set that is itself a chain: the trust log is append-only,
   * so of any two of its commits one reaches the other, and the one reaching
   * the rest is the one an event must be at least as new as.
   */
  const trustFloor = Effect.fnUntraced(function* (commit: Oid) {
    let floor: Oid | null = null;
    for (const ancestor of ancestors.get(commit) ?? []) {
      const named = heads.get(ancestor);
      if (named === undefined || named === floor) continue;
      if (floor === null || (yield* reachesTrust(named, floor))) floor = named;
    }
    return floor;
  });

  for (const entry of events) {
    const payload = entry.payload;

    // A redacted event: the commit and its place in the chain survive, the
    // content does not. It contributes nothing further — no thread, no review,
    // no state transition — and, importantly, it blanks nothing else. The id
    // in its commit message is unsigned, so treating that as a tombstone would
    // let anybody with `source.push` blank another member's review by pushing
    // a junk event that names it. Redactions come from `event.redacted`
    // payloads, which are signed and capability-checked, and `skip` is where
    // that decision arrives.
    if (payload === null || skip.has(entry.commit)) continue;

    const invalid = yield* Event.validate(payload, genesis.repoId).pipe(
      Effect.as(null),
      Effect.catchTag("Invalid", (error) => Effect.succeed(error.reason)),
    );
    if (invalid !== null) {
      rejected.push({ commit: entry.commit, reason: invalid });
      continue;
    }
    if (payload.pr !== pr) {
      rejected.push({ commit: entry.commit, reason: `event belongs to ${payload.pr}` });
      continue;
    }

    // The trust head an event names is written by its own signer, and a
    // forward-only revocation is judged by whether that head already reached
    // it. Left unconstrained, a revoked member could name any pre-revocation
    // commit and have their capabilities recovered from `former`, which is the
    // revocation not applying at all. What they cannot do is rewrite the
    // events they are building on: the pull request's history is hash-linked,
    // so an event whose own ancestors were written against a *later* trust
    // head is claiming to have seen less than the conversation it is joining.
    //
    // Held to that floor rather than refused for falling short of it. Hub refs
    // and the trust log replicate as separate refs, so a client whose log lags
    // the conversation writes an older head honestly and often — and refusing
    // dropped those comments, reviews and approvals *permanently*, since the
    // floor comes from a history that only grows and re-folding after the log
    // caught up could not rescue them. Reading the event as having seen the
    // floor keeps the property intact — nobody escapes a revocation their own
    // ancestors had already seen — and costs an honest straggler nothing.
    const declared = trustHeadOf(payload.trustHead);
    const floor = yield* trustFloor(entry.commit);
    const behind = floor !== null && !(yield* reachesTrust(declared, floor));
    const effective = behind ? floor : declared;

    // Verified once for this event and reused by `alsoHolds` below: several
    // events cost a second capability check, and re-verifying up to
    // `MAX_SIGNATURES` attacker-supplied signatures to ask a second question
    // about the same bytes doubles the work on the synchronous push path.
    const signed = yield* Verify.signers(entry.bytes, entry.signatures);
    // The *winning* `pr.opened` is judged once, by the pass that decided which
    // opening won; see `settled`. Everything else — a second `pr.opened`
    // included — is judged here, against the floor.
    //
    // Narrowed to the winner deliberately. Skipping the floor for every
    // `pr.opened` let a revoked or narrowed author land a *retargeting* one by
    // back-dating its trust head, rewriting `base` and freezing the protected
    // branch the approved pull request was the route to — the same event as
    // `pr.updated`, which the floor does catch. The opening itself keeps the
    // pre-pass verdict, which is what stops the two passes disagreeing and
    // leaving the pull request with a winner it can read no `base` from.
    const decided = entry.commit === opening.commit ? settled.get(entry.commit) : undefined;
    // A tombstone is the one event this repository acts on irreversibly, so
    // its verdict must not move afterwards. Judged like the rest, an expiring
    // grant made `redacted` shrink on a wall clock: `gc` stopped excluding a
    // payload the operator had been told was gone and went back to protecting
    // and serving it, the second pass stopped reading the target as absent,
    // and the host that had already deleted the blob folded a pull request no
    // replica agreed with — on the boundary that decides whether the branch
    // behind it may move.
    const irreversible = payload.type === "event.redacted";
    const judge = (permanent: boolean) =>
      Verify.authorize({
        projection: trust,
        evaluatedAt,
        bytes: entry.bytes,
        signatures: entry.signatures,
        signed,
        capability: Event.capabilityFor(payload),
        made: { at: new Date(payload.issuedAt), trustHead: effective },
        seen: ancestry,
        contains: inTrustLog,
        permanent,
      });
    const authorized = decided ?? (yield* judge(irreversible));
    // What establishes a merge is kept with a way to re-judge it without
    // expiry; see the durable settlement after the loop.
    if (
      payload.type === "pr.opened" ||
      payload.type === "pr.updated" ||
      payload.type === "pr.merged"
    ) {
      const asOfThen = (capability: string) =>
        Verify.authorize({
          projection: trust,
          evaluatedAt,
          bytes: entry.bytes,
          signatures: entry.signatures,
          signed,
          capability,
          made: { at: new Date(payload.issuedAt), trustHead: effective },
          seen: ancestry,
          contains: inTrustLog,
          ignoreExpiry: true,
        });
      establishing.push({
        commit: entry.commit,
        type: payload.type,
        head: Event.unqualify(payload.head),
        landed: payload.type === "pr.merged" ? Event.unqualify(payload.mergeCommit) : null,
        id: payload.id,
        verdict: () => asOfThen(Event.capabilityFor(payload)),
        merger: () => asOfThen("hub.merge"),
      });
    }

    // Recorded when the head it names is a commit this replica's trust log
    // actually holds — a fabricated one passes its own floor check, having no
    // ancestors to be behind, and would then become a floor nothing can reach,
    // since `Log.ancestry` of a commit nobody has is empty — and when the
    // event is authorized under the reading that cannot move.
    //
    // That reading, not the ordinary one, because the floor is what a
    // *permanent* verdict is judged against, and a floor built from verdicts
    // that move is not permanent at all. An ancestor refused on the wall clock
    // — its signer's grant lapsed — was written by a member in good standing
    // and is part of what the conversation had seen; dropped from the floor it
    // lowers the floor for every descendant, and a tombstone judged today
    // against a late floor is judged next month against its own older declared
    // head and refused. The host that already deleted the payload is then
    // folding a history no replica agrees with, which is the divergence
    // `permanent` exists to remove, reached with no attacker at all. Raising
    // the floor is the conservative direction in any case: an event that falls
    // short of it is read as having seen it, never refused for it.
    const durable = authorized.ok || irreversible ? authorized.ok : (yield* judge(true)).ok;
    if (durable && effective !== null && (yield* inTrustLog(effective))) {
      heads.set(entry.commit, effective);
    }

    if (!authorized.ok) {
      rejected.push({ commit: entry.commit, reason: authorized.reason });
      continue;
    }

    const signer = authorized.principal.fingerprint;
    const stable = authorized.identity?.principal ?? null;

    // The claim is per *author*, not per id, and that is the whole defence.
    // An id is chosen by whoever writes the event, so a global claim let the
    // first commit in topological order — a tie broken by the bare oid, which
    // anybody able to write a hub ref can grind — evict a stranger's event
    // that happened to share it. Scoped to the signer, a duplicate can only
    // ever displace its own author's earlier event, which is a mistake rather
    // than an attack. Every collection below that an author owns is keyed the
    // same way, so no author can overwrite another's entry either; `checks`
    // is deliberately not — a check is keyed by its name and revision because
    // a re-run is meant to replace the last result, and the capability that
    // charges for it is scoped per check name.
    const mine = keyOf(signer, payload.id);
    const previous = claimed.get(mine);
    if (previous !== undefined) {
      rejected.push({
        commit: entry.commit,
        reason: `${signer} already used event id ${payload.id} in ${previous}`,
      });
      continue;
    }
    // Claimed below, once the event's *own* branch has accepted it. Claimed
    // here, an event that the switch then refuses still burned the slot: a
    // `source.push` holder could replay a pull request's signed `pr.opened` as
    // a parentless commit with a ground-down oid, have it sort first, claim
    // the id, be refused for not being the winning opening — and the genuine
    // opening was then dropped as the duplicate, leaving the pull request with
    // no `base` and no `head` and the protected branch behind it unpushable,
    // on a ref that only grows.
    const already = rejected.length;

    const issued = new Date(payload.issuedAt);
    if (issued > at) at = issued;

    /**
     * Whether this event's signer also holds a second capability.
     *
     * Several events cost one capability to *make* and a higher one to make
     * about somebody else's work: retargeting a pull request, closing it,
     * dismissing a review. `capabilityFor` sees only the payload, so the
     * author comparison and this second check are what the difference is made
     * of. Judged against the same trust head, so it is ordered like everything
     * else here.
     */
    const alsoHolds = (capability: string) =>
      Verify.authorize({
        projection: trust,
        evaluatedAt,
        bytes: entry.bytes,
        signatures: entry.signatures,
        signed,
        capability,
        made: { at: issued, trustHead: effective },
        seen: ancestry,
        contains: inTrustLog,
      });

    switch (payload.type) {
      case "pr.opened": {
        // The opening event establishes the author; any *other* `pr.opened`
        // rewrites the title, description and base of a pull request somebody
        // else opened, and is held to the same rule as `pr.updated` below.
        // Which one opens it is decided by descent, above, and not by which
        // one this loop happens to reach first.
        const opens = entry.commit === opening.commit;
        if (!opens && signer !== author && !(yield* alsoHolds("hub.merge")).ok) {
          rejected.push({
            commit: entry.commit,
            reason: "re-opening somebody else's pull request needs hub.merge",
          });
          break;
        }

        // The winner supplies the content. Withholding it when the opening was
        // contested left `base` empty, which `protectedBranch` matches against
        // nothing — so a competing `pr.opened` froze the very pull request it
        // was pushed at, which is the denial the capability charges exist to
        // stop. Capturing the content instead requires *winning descent*, and
        // that means being an ancestor of the events the pull request already
        // has: impossible for a forgery on any pull request with activity, and
        // an approved one has activity by definition.
        // By descent, exactly as the head is, and for the same reason. Taken
        // in fold order, the last `pr.opened` the walk reached won — and that
        // order breaks ties by oid, which whoever writes the commit grinds. A
        // sibling `pr.opened` ground *below* an existing approval folds first,
        // so the approval is then recorded against the base the sibling chose
        // and is not stale: an approval given for `refs/heads/docs` satisfied
        // a protected `refs/heads/main`.
        // Recorded here as well as in the pre-pass. The two judge the same
        // event against different heads — the pre-pass against the one it
        // declares, the loop against the floor its ancestors raise it to — so
        // an opening the pre-pass refused can be accepted here, supply the
        // title, description and base, and leave its signer out of the set
        // `approvals` excludes. A `hub.create-pr` holder who also holds
        // `hub.approve` could then satisfy a protected branch's one required
        // approval on their own by declaring a stale head on a second
        // `pr.opened`.
        openers.add(signer);
        for (const principal of (yield* principalsOf(authorized)).principals) {
          openerPrincipals.add(principal);
        }
        openings.push({
          commit: entry.commit,
          id: payload.id,
          title: payload.title,
          description: payload.description,
          base: Event.branchRef(payload.base),
        });
        // Authorship comes from the opening that *won*, and from nothing else.
        // Applied to every accepted `pr.opened`, a second one the pre-pass had
        // refused but the loop accepted — the floor raises the head it is
        // judged against, which can reach a broader grant — claimed authorship
        // of somebody else's pull request by folding first. And a contested
        // opening still confers none at all.
        if (opens && !opening.contested) author ??= signer;
        const head = Event.unqualify(payload.head);
        if (head !== null) proposed.add(head);
        if (head !== null) {
          headSetters.push({ commit: entry.commit, id: payload.id, head });
        }
        break;
      }

      case "pr.updated": {
        // Moving the head stales every approval of the revision it replaces.
        // Charged only `hub.create-pr`, that let any hub writer retarget
        // somebody else's approved pull request and, with it, block the
        // protected branch that pull request was the route to — the same
        // denial `pr.closed` is defended against.
        //
        // `author === null` is *not* a licence. An attacker can push a
        // parentless event and a join reaching it, and `Dag.topological`
        // orders parentless commits by oid — so grinding a low one folds it
        // before the `pr.opened` that establishes the author, and a guard
        // written as `author !== null && …` was inert exactly there.
        if (signer !== author && !(yield* alsoHolds("hub.merge")).ok) {
          rejected.push({
            commit: entry.commit,
            reason: "retargeting somebody else's pull request needs hub.merge",
          });
          break;
        }

        const head = Event.unqualify(payload.head);
        if (head !== null) {
          openers.add(signer);
          for (const principal of (yield* principalsOf(authorized)).principals)
            openerPrincipals.add(principal);
        }
        // Whoever moved the head proposed the revision under review, which is
        // the thing `approvals` excludes. Keyed on the opening alone, a member
        // holding `hub.merge` could push a revision onto somebody else's pull
        // request and then approve it — self-approval wearing another event's
        // name.
        if (head !== null) proposed.add(head);
        if (head !== null) {
          headSetters.push({ commit: entry.commit, id: payload.id, head });
        }
        break;
      }

      case "pr.closed":
      case "pr.reopened": {
        // Deciding a pull request's fate is not the same authority as opening
        // one. `hub.create-pr` is the lowest-privileged hub capability, and
        // charging closing to it let anybody holding it close somebody else's
        // approved pull request — after which `protectedBranch` skips it and
        // the branch it was approved for cannot be moved at all. Its own
        // author may always close it; anybody else needs `hub.merge`, which is
        // the capability for settling a pull request.
        // As in `pr.updated`: an event folded before the opening one has no
        // author to compare against, and treating that as permission let a
        // parentless `pr.closed` close a pull request its signer had no
        // authority over.
        if (signer !== author && !(yield* alsoHolds("hub.merge")).ok) {
          rejected.push({
            commit: entry.commit,
            reason: `${payload.type} by somebody other than the author needs hub.merge`,
          });
          break;
        }
        // A merge is final; closing or reopening after it would be a later
        // event undoing a state that has already landed in the branch. Not
        // guarded here any more because it cannot be: merges are settled after
        // this loop, and settling them last is what makes them final — in fold
        // order as well as in history, which the guard could only manage in
        // one of the two.
        stateSetters.push({
          commit: entry.commit,
          id: payload.id,
          state: payload.type === "pr.closed" ? "closed" : "open",
        });
        break;
      }

      case "pr.merged":
        // Collected, not applied. "Merged" is the one pull-request state with
        // no way back — `pr.closed` and `pr.reopened` both stop at it, and
        // deliberately, since the merge has already landed in the branch — so
        // the event that reaches it has to be about the revision this pull
        // request actually proposed. Applied unconditionally, one stray
        // `pr.merged` naming any revision at all took an approved pull request
        // out as the route to its protected branch, permanently, on a ref that
        // cannot be rewound: the same denial `pr.closed` is guarded against,
        // through the one door where closing it again does not help.
        //
        // Settled after the loop because "did this pull request propose that
        // revision?" is a question about the whole history. Fold order
        // interleaves concurrent branches, so a merge can be reached before
        // the `pr.updated` that proposed what it names, and judging it in
        // place would turn an honest merge into a rejection on ordering alone.
        // Which merge wins does not change: any accepted one makes the pull
        // request merged, whatever order it was folded in, exactly as before.
        merges.push({
          commit: entry.commit,
          head: Event.unqualify(payload.head),
          landed: Event.unqualify(payload.mergeCommit),
          mine,
          id: payload.id,
        });
        break;

      case "review.submitted": {
        const head = Event.unqualify(payload.head);
        if (head === null) break;
        const resolvedClaims = yield* principalsOf(authorized);
        const reviewEntry: Review = {
          id: payload.id,
          author: signer,
          principal: stable,
          claims: resolvedClaims.principals,
          claimsUnknown: resolvedClaims.unavailable,
          head,
          // Filled in below, from the openings this review descends from
          // rather than from whichever one the walk happened to reach first.
          base: "",
          commit: entry.commit,
          decision: payload.decision,
          body: payload.body,
          at: issued,
          dismissed: false,
          stale: false,
        };
        reviews.set(mine, reviewEntry);
        break;
      }

      case "review.dismissed": {
        // By claimant, like every other cross-reference. Resolved by bare id
        // this dropped every review sharing it, so a `hub.review` holder could
        // nullify an `hub.approve` holder's approval by posting a review that
        // re-used its id and then dismissing that.
        const found = byEventId(reviews, payload.review, ancestors);
        if (found === null || found === "ambiguous") {
          rejected.push({
            commit: entry.commit,
            reason:
              found === null ? `no review ${payload.review}` : `ambiguous review ${payload.review}`,
          });
          break;
        }
        // Nullifying somebody else's approval costs what making one costs.
        // Charged `hub.review`, the lower capability could cancel the higher
        // one's word — and a repository requiring two approvals could be held
        // at one by anybody who may review. A reviewer may always withdraw
        // their own.
        if (found.value.author !== signer && !(yield* alsoHolds("hub.approve")).ok) {
          rejected.push({
            commit: entry.commit,
            reason: "dismissing somebody else's review needs hub.approve",
          });
          break;
        }
        dismissed.add(found.key);
        break;
      }

      case "comment.created":
        threads.set(mine, {
          id: payload.id,
          commit: entry.commit,
          path: payload.path,
          side: payload.side,
          line: payload.line,
          head: payload.head === null ? null : Event.unqualify(payload.head),
          resolved: false,
          comments: [{ id: payload.id, author: signer, body: payload.body, at: issued }],
        });
        break;

      case "comment.replied": {
        const found = byEventId(threads, payload.thread, ancestors);
        // A reply to a thread that does not exist is not a thread: dropping it
        // is what keeps a projection from inventing one out of a typo. And a
        // reference that two threads answer to is a reference to neither —
        // guessing would let a second claimant capture the first one's replies.
        if (found === null || found === "ambiguous") {
          rejected.push({
            commit: entry.commit,
            reason:
              found === null ? `no thread ${payload.thread}` : `ambiguous thread ${payload.thread}`,
          });
          break;
        }
        threads.set(found.key, {
          ...found.value,
          comments: [
            ...found.value.comments,
            { id: payload.id, author: signer, body: payload.body, at: issued },
          ],
        });
        break;
      }

      case "comment.resolved":
      case "comment.reopened": {
        const found = byEventId(threads, payload.thread, ancestors);
        // Said out loud, like every other cross-reference: a pull request held
        // shut by `requireResolvedThreads` needs somewhere to show why.
        if (found === null || found === "ambiguous") {
          rejected.push({
            commit: entry.commit,
            reason:
              found === null ? `no thread ${payload.thread}` : `ambiguous thread ${payload.thread}`,
          });
          break;
        }

        // Resolving a thread is what satisfies `requireResolvedThreads`, and
        // reopening one is what withholds it — so neither is something any
        // `hub.comment` holder may do to a thread that is not theirs. The
        // thread's own author may always settle it; anybody else needs
        // `hub.review`, the capability for judging somebody else's work.
        const opener = found.value.comments[0]?.author;
        if (opener !== signer && !(yield* alsoHolds("hub.review")).ok) {
          rejected.push({
            commit: entry.commit,
            reason: `${payload.type} on somebody else's thread needs hub.review`,
          });
          break;
        }

        threads.set(found.key, {
          ...found.value,
          resolved: payload.type === "comment.resolved",
        });
        break;
      }

      case "check.started":
      case "check.completed": {
        const head = Event.unqualify(payload.head);
        if (head === null) break;
        // Keyed by name and revision: a check re-run against the same head
        // replaces its own result, and one against a new head is a new answer.
        //
        // A *start* never replaces a finish for the same name and revision.
        // The two share a slot and are applied in fold order, which is
        // topological with an oid tie-break — so a `check.started` that
        // arrived on another replica and came back through a join could land
        // after the `check.completed` it belongs with, turn a recorded success
        // back into "started", and hold the protected branch shut on every
        // replica until somebody signed a fresh completion. A finish is the
        // answer; re-running the check is what replaces it, and that arrives
        // as another finish.
        //
        // Concurrent results for one slot are settled after the loop, by the
        // same causal rule as everything else, rather than by which one the
        // walk reached last — an oid order anybody holding the capability can
        // grind (formal/hub, `checks`).
        const slot = `${payload.name}@${head}`;
        checkEvents.set(slot, [
          ...(checkEvents.get(slot) ?? []),
          {
            commit: entry.commit,
            id: payload.id,
            check: {
              name: payload.name,
              provider: payload.provider,
              head,
              status: payload.type === "check.started" ? "started" : payload.status,
              url: payload.type === "check.completed" ? payload.url : null,
              at: issued,
              author: signer,
            },
          },
        ]);
        break;
      }

      case "event.redacted": {
        // By commit, which is what the tombstone signs. Resolving the id
        // instead worked exactly once: the payload an id is read from is the
        // payload the tombstone deletes, so every later projection lost the
        // target and stopped excluding its blob — the removal undoing itself
        // the first time anything rebuilt the state.
        const targetCommit = Event.unqualify(payload.targetCommit);
        if (targetCommit === null || !parents.has(targetCommit)) {
          rejected.push({
            commit: entry.commit,
            reason: `${payload.targetCommit} is not an event of this pull request`,
          });
          break;
        }
        if (targetCommit === entry.commit) {
          rejected.push({ commit: entry.commit, reason: "a tombstone cannot remove itself" });
          break;
        }
        // Nor another tombstone. A tombstone is the *record* of a removal, and
        // removing it would take its target's blob back out of the excluded
        // set — so the redaction would quietly undo itself the next time
        // anything packed or collected. `PullRequest.redact` already refuses
        // to write one; the fold has to refuse to honour one, because a
        // replica sees the event and never the command.
        if (byCommit.get(targetCommit)?.payload?.type === "event.redacted") {
          rejected.push({
            commit: entry.commit,
            reason: "a tombstone is the record of a removal and is not itself removable",
          });
          break;
        }
        redacted.add(targetCommit);
        break;
      }
    }

    // The slot is the accepted event's, and nobody else's; see `already`.
    if (rejected.length === already) {
      claimed.set(mine, entry.commit);
      byId.set(payload.id, [...(byId.get(payload.id) ?? []), entry.commit]);
    }
  }

  state = causalWinner(stateSetters, parents)?.state ?? "open";
  for (const [slot, results] of checkEvents) {
    // A start never replaces a finish for the same name and revision: a
    // `check.started` that came back through a join must not turn a recorded
    // success back into "started" and hold a protected branch shut. Among
    // finishes, or among starts where nothing has finished, the causal rule.
    const finished = results.filter((result) => result.check.status !== "started");
    const winner = causalWinner(finished.length > 0 ? finished : results, parents);
    if (winner !== null) checks.set(slot, winner.check);
  }

  const accepted: Array<(typeof merges)[number]> = [];
  for (const merge of merges) {
    if (merge.head === null || !proposed.has(merge.head)) {
      rejected.push({
        commit: merge.commit,
        reason: `pr.merged names ${merge.head ?? "no revision"}, which this pull request never proposed`,
      });
      // And the id goes back. The loop hands a slot to every event it did not
      // reject, and this one is rejected — a slot later than the loop, but the
      // same slot. Kept, it would leave `claims` resolving that id to an event
      // nothing accepted, and its author unable to ever use the id again.
      if (claimed.get(merge.mine) === merge.commit) claimed.delete(merge.mine);
      const under = byId.get(merge.id)?.filter((oid) => oid !== merge.commit);
      if (under !== undefined) {
        if (under.length === 0) byId.delete(merge.id);
        else byId.set(merge.id, under);
      }
      continue;
    }
    accepted.push(merge);
  }
  // Merged is the one state with no way back (hub.md §10), so it is settled a
  // second time, against what cannot lapse, where the ordinary reading found
  // no merge. Two things used to take it back with nobody doing anything
  // wrong (formal/hub, `expiry` and `redact`):
  //
  // - Expiry. Stored events are judged against today's clock, so once the
  //   author's or the merger's grant lapsed, the proposal or the merge stopped
  //   counting and the pull request read as open — a route to its protected
  //   branch again. Here both are judged as of when they were made.
  // - Redaction. A tombstone removes what an event said, and so the head a
  //   `pr.updated` proposed. A merge whose head nothing readable proposed still
  //   stands when a redacted event sits beneath it: the merger saw that event,
  //   and its content is exactly what redaction is allowed to remove.
  //
  // Revocation is untouched: a revoked key's events count here exactly as
  // little as anywhere else.
  // Only where some `pr.merged` exists and none was accepted: an open pull
  // request with no merge on it pays nothing for this on the push path.
  if (accepted.length === 0 && establishing.some((event) => event.type === "pr.merged")) {
    const durableProposed = new Set<Oid>();
    // The opening that won, or — where its author has since expired, so the
    // ordinary pass found no winner — the only opening that stands as of
    // when it was made. Two such openings are contested, and confer nothing.
    const standing: Array<{
      readonly head: Oid | null;
      readonly by: Fingerprint;
      readonly commit: Oid;
    }> = [];
    for (const event of establishing) {
      if (event.type !== "pr.opened") continue;
      const verdict = yield* event.verdict();
      if (verdict.ok) {
        standing.push({
          head: event.head,
          by: verdict.principal.fingerprint,
          commit: event.commit,
        });
      }
    }
    const first =
      standing.find((event) => event.commit === opening.commit) ??
      (standing.length === 1 ? standing[0] : undefined);
    const opener: Fingerprint | null = first?.by ?? null;
    if (first?.head !== undefined && first.head !== null) durableProposed.add(first.head);
    for (const event of establishing) {
      if (event.type !== "pr.updated" || event.head === null) continue;
      const verdict = yield* event.verdict();
      if (!verdict.ok) continue;
      if (verdict.principal.fingerprint !== opener && !(yield* event.merger()).ok) continue;
      durableProposed.add(event.head);
    }
    for (const event of establishing) {
      if (event.type !== "pr.merged" || event.head === null) continue;
      const beneath = ancestors.get(event.commit);
      const proposedBeneath =
        durableProposed.has(event.head) || [...skip].some((gone) => beneath?.has(gone) === true);
      if (!proposedBeneath) continue;
      if (!(yield* event.verdict()).ok) continue;
      accepted.push({
        commit: event.commit,
        head: event.head,
        landed: event.landed,
        mine: "",
        id: event.id,
      });
    }
  }

  // Two accepted merges of different revisions name the commit that landed by
  // the causal rule, not by which one the walk reached last.
  const landedBy = causalWinner(accepted, parents);
  if (landedBy !== null) {
    state = "merged";
    mergeCommit = landedBy.landed;
  }

  const head = causalWinner(headSetters, parents)?.head ?? null;
  const opened = causalWinner(openings, parents);
  const title = opened?.title ?? "";
  const description = opened?.description ?? "";
  const base = opened?.base ?? "";

  /**
   * The base a review was actually given for.
   *
   * The winning opening among the review's ancestors, using the same causal/ID
   * rule as the PR content. Fold order breaks ties by oid, which whoever writes the
   * commit grinds — so a sibling `pr.opened` ground below an existing approval
   * folded first, the approval was recorded against the base that sibling
   * chose, and an approval given for `refs/heads/docs` satisfied a protected
   * `refs/heads/main`. Descent is the relation nobody can grind, which is why
   * the head already uses it.
   */
  const baseGiven = (commit: Oid): string =>
    causalWinner(
      openings.filter(
        (opening) =>
          opening.commit === commit || ancestors.get(commit)?.has(opening.commit) === true,
      ),
      parents,
    )?.base ?? base;

  return {
    id: pr,
    title,
    description,
    base,
    head,
    state,
    author,
    mergeCommit,
    reviews: [...reviews.entries()].map(([key, review]) => {
      const given = baseGiven(review.commit);
      return {
        ...review,
        base: given,
        dismissed: dismissed.has(key),
        // Stale, not gone: the statement stays true about the revision it named,
        // and about the branch it named it for.
        stale: head === null || review.head !== head || given !== base,
      };
    }),
    threads: [...threads.values()],
    checks: [...checks.values()],
    claims: byId,
    openers,
    openerPrincipals,
    redacted,
    rejected,
    at,
  } satisfies PullRequest;
});

/**
 * The approvals a merge policy may count.
 *
 * Not merely "approve" events: an approval of a revision that has since been
 * replaced says nothing about the revision being merged, a dismissed one has
 * been withdrawn, and a pull request's own author approving their own work is
 * not review at all — it is the thing review exists to be independent of.
 * All three are excluded here so that no caller has to remember to.
 */
export const approvals = (pullRequest: PullRequest): ReadonlyArray<Review> => {
  // One per approver, not one per event — counting events would let a single
  // member satisfy "two approvals required" alone — and it is each author's
  // *latest* word that counts, so a later "request changes" withdraws their
  // earlier approval rather than sitting beside it.
  const latest = new Map<string, Review>();
  for (const review of pullRequest.reviews) {
    if (review.stale || review.dismissed) continue;
    // Fail closed when identity resolution was unavailable: we cannot prove
    // this reviewer is independent of the opener or other reviewers.
    if (review.claimsUnknown === true) continue;
    // Self-approval satisfies nothing. Without this, one member holding
    // `hub.approve` opened a pull request for their own commit, approved it,
    // and cleared `requiredApprovals` on a protected branch alone. Every
    // claimed opener, not merely `author`: a contested opening establishes no
    // author, and an approval from either claimant is still their own.
    if (pullRequest.openers.has(review.author)) continue;
    // Every principal the reviewer speaks for, against every principal an
    // opener speaks for. Keyed on the *authorizing* identity alone, one human
    // holding a direct key here and a principal enrolled elsewhere cleared
    // their own bar in either direction: open by the route that records no
    // principal and approve by the one that does, or the reverse.
    if (review.claims.some((principal) => pullRequest.openerPrincipals.has(principal))) continue;
    // A verdict, and only a verdict. A `comment` review takes no position —
    // it costs `hub.review` rather than `hub.approve`, which is the whole
    // difference — so letting one supersede was the lower capability
    // cancelling an approval, the very thing `review.dismissed` charges
    // `hub.approve` to stop.
    if (review.decision === "comment") continue;
    // Deduplicate across both direct key and stable identity claims so one
    // person holding both cannot satisfy `requiredApprovals` twice.
    const canonical =
      review.principal ??
      (review.claims.length > 0 ? [...review.claims].sort()[0]! : review.author);
    latest.set(canonical, review);
  }
  return [...latest.values()].filter((review) => review.decision === "approve");
};

/**
 * Whether every named check has succeeded against a stated revision.
 *
 * A check is bound to an exact object id, so which revision is being asked
 * about is the caller's to say. Usually it is the pull request's own head —
 * `checksPassed` is that question. A merge queue candidate is the other one:
 * what a required check has to have run against there is the *combination*
 * being landed, not the pull request's head in isolation, because the failure
 * a queue exists to catch is the one that appears only once the changes are
 * composed. Both readings share this so neither can drift from the capability
 * scoping the fold already applied — a check counts here only because
 * `hub.check:<name>` let it into `checks` in the first place.
 *
 * `null` is "no revision", which nothing can have run against: it passes only
 * a repository that requires no checks at all.
 */
export const checksPassedAt = (
  pullRequest: PullRequest,
  required: ReadonlyArray<string>,
  revision: Oid | null,
): boolean => {
  if (revision === null) return required.length === 0;
  for (const name of required) {
    const check = pullRequest.checks.find(
      (candidate) => candidate.name === name && candidate.head === revision,
    );
    if (check === undefined || check.status !== "success") return false;
  }
  return true;
};

/** Whether every named check has succeeded against the current head. */
export const checksPassed = (pullRequest: PullRequest, required: ReadonlyArray<string>): boolean =>
  checksPassedAt(pullRequest, required, pullRequest.head);
