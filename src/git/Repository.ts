/**
 * Repository operations.
 *
 * Every failure is in the type — a signature says that `commit` can lose a
 * race — ref updates go through one compare-and-swap path, and the hooks run
 * inside the same pipeline as the ref update instead of beside it.
 *
 * Storage reads go through this service rather than the stores directly — that
 * is what keeps `ObjectStore`/`RefStore` out of the HTTP handlers' requirements
 * later on. See the readme's "Do not reach past the domain".
 *
 * The file is one service interface and its one implementation, and its size
 * follows from the surface, not from algorithms accumulating here: the
 * three-way walk lives in `Merge.ts`, reachability and maintenance in
 * `Maintenance.ts`, and replay/bisect/path-history in their own modules. A
 * method whose body outgrows a screen is a candidate for the same move.
 */
import { Context, Effect, Layer, Option, Result, Schedule, Stream } from "effect";
import * as TraversalBudget from "./TraversalBudget.ts";
import {
  type HookRejected,
  Invalid,
  ObjectNotFound,
  type PackCorrupt,
  type RequestLimitExceeded,
  RefConflict,
  type StorageFailure,
} from "./Error.ts";
import {
  type CommitInfo,
  EMPTY_TREE_OID,
  encodeCommit,
  encodeTag,
  encodeTree,
  isFileMode,
  isGitlink,
  isSymlink,
  isTree,
  parseCommit,
  parseTag,
  parseTree,
  type Signature,
  type TagInfo,
  type TreeEntry,
} from "./Format.ts";
import { mergeTrees, type Strategy as MergeStrategy } from "./Merge.ts";
import * as Maintenance from "./Maintenance.ts";
import { reachable } from "./Maintenance.ts";
import * as Pack from "./Pack.ts";
import { PackStore } from "./Packed.ts";
import * as Search from "./Search.ts";
import {
  isOid,
  isUnsafeGitSegment,
  ObjectStore,
  pathSegments,
  type Oid,
  type RawObject,
  type ReflogEntry,
  RefStore,
  type RefUpdate,
} from "./Store.ts";

export interface Commit extends CommitInfo {
  readonly oid: Oid;
}

export interface ReceiveResult {
  readonly ref: string;
  readonly from: Oid | null;
  readonly to: Oid | null;
  readonly ok: boolean;
  readonly reason?: string;
}

/** One path's worth of change against a tree. */
export interface FileChange {
  /** Slash-separated, relative to the tree root. */
  readonly path: string;
  /** `null` removes the path, unless `oid` names what to put there instead. */
  readonly content: Uint8Array | null;
  /**
   * The entry's object, when the caller already has it and there is nothing
   * to write. A gitlink is the case that needs it: the commit it names lives
   * in another repository, so there are no bytes to store — hashing `content`
   * would invent a blob and the submodule would come back as a text file.
   */
  readonly oid?: Oid;
  /** git file mode; `100644` unless said otherwise. */
  readonly mode?: string;
}

const TREE_MODE = "40000";

/** What upload-pack asks for, shallow options included. */
export interface FetchRequest {
  readonly wants: ReadonlyArray<Oid>;
  readonly haves: ReadonlyArray<Oid>;
  /** Boundaries the client already records; their parents are absent there. */
  readonly clientShallow?: ReadonlyArray<Oid>;
  /** `deepen <n>`: commits this far from a want keep their parents hidden. */
  readonly depth?: number | undefined;
  /** `deepen-since`: nothing committed before this. */
  readonly since?: Date | undefined;
  /** `deepen-not <ref>`: nothing reachable from these. */
  readonly notRefs?: ReadonlyArray<string>;
  /**
   * Objects a tree may name and the pack must not carry.
   *
   * Redaction's shape from this side. A tombstoned payload's blob is deleted
   * while the tree naming it survives — the hash chain depends on that tree —
   * so a walk that treats every named object as required fails the whole
   * fetch the moment anything is redacted. The caller supplies the set,
   * because "which absences are explained" is a question about tombstones and
   * this layer has never heard of one.
   */
  readonly exclude?: ReadonlySet<Oid>;
}

export type { FsckProblem, FsckReport, GcReport } from "./Maintenance.ts";
import type { FsckReport as FsckReportType, GcReport as GcReportType } from "./Maintenance.ts";

export interface MergeConflict {
  readonly path: string;
  /** Why it could not be resolved, in the vocabulary git uses for it. */
  readonly reason: "content" | "add/add" | "modify/delete" | "binary";
}

export interface MergeOutcome {
  readonly kind: "up-to-date" | "fast-forward" | "merged" | "conflicted";
  /** The commit the merge produced, or `null` when it conflicted. */
  readonly commit: Oid | null;
  readonly tree: Oid | null;
  readonly base: Oid | null;
  readonly conflicts: ReadonlyArray<MergeConflict>;
}

export interface TreeFile {
  readonly path: string;
  readonly mode: string;
  readonly oid: Oid;
}

export interface FetchPlan {
  /** New boundaries the client must record. */
  readonly shallow: ReadonlyArray<Oid>;
  /** Boundaries it may forget, because their parents are in this pack. */
  readonly unshallow: ReadonlyArray<Oid>;
  readonly oids: ReadonlyArray<Oid>;
}

/**
 * Resolve tag revisions while leaving raw object readers unchanged. Consumers
 * then require the terminal object to be a commit or a tree as appropriate.
 */
const peelTags = Effect.fn("Repository.peelTags")(function* (
  repository: Pick<Repository["Service"], "readObject" | "readTag">,
  oid: Oid,
) {
  let current = oid;
  for (;;) {
    const object = yield* repository.readObject(current);
    if (object.type === "tag") {
      current = (yield* repository.readTag(current)).object;
      continue;
    }
    return { oid: current, object };
  }
});

/** The tree a revision names, shared by CLI, HTTP, archive, and search. */
export const treeAt = Effect.fn("Repository.treeAt")(function* (
  repository: Pick<Repository["Service"], "readObject" | "readCommit" | "readTag">,
  oid: Oid,
) {
  const target = yield* peelTags(repository, oid);
  if (target.object.type === "tree") return target.oid;
  return (yield* repository.readCommit(target.oid)).tree;
});

export const commitAt = Effect.fn("Repository.commitAt")(function* (
  repository: Pick<Repository["Service"], "readObject" | "readTag">,
  oid: Oid,
) {
  const target = yield* peelTags(repository, oid);
  if (target.object.type !== "commit") return yield* new ObjectNotFound({ oid: target.oid });
  return target.oid;
});

export class Repository extends Context.Service<
  Repository,
  {
    readonly refs: Effect.Effect<ReadonlyArray<readonly [string, Oid]>, StorageFailure>;
    readonly resolve: (name: string) => Effect.Effect<Oid | null, StorageFailure>;
    /**
     * What the ref itself holds, without following a symbolic one.
     *
     * The pairing `setRef`'s and `receive`'s `expected` is checked against:
     * comparing a compare-and-swap against the *resolved* value of a symbolic
     * ref names an oid the store will never agree with, so every such write
     * would fail as a conflict against a value nobody wrote.
     */
    readonly readRef: (name: string) => Effect.Effect<Oid | null, StorageFailure>;
    readonly head: Effect.Effect<string, StorageFailure>;
    /** Point HEAD at a ref — what a checkout does last. */
    readonly setHead: (ref: string) => Effect.Effect<void, StorageFailure | Invalid>;

    readonly readCommit: (oid: Oid) => Effect.Effect<CommitInfo, ObjectNotFound | StorageFailure>;
    /** A history view: shallow boundaries have no parents. Raw reads stay unchanged. */
    readonly readHistoryCommit: (
      oid: Oid,
    ) => Effect.Effect<CommitInfo, ObjectNotFound | StorageFailure>;
    readonly shallow: RefStore["Service"]["shallow"];
    readonly updateShallow: RefStore["Service"]["updateShallow"];
    readonly readTree: (
      oid: Oid,
    ) => Effect.Effect<ReadonlyArray<TreeEntry>, ObjectNotFound | StorageFailure>;
    readonly readBlob: (oid: Oid) => Effect.Effect<Uint8Array, ObjectNotFound | StorageFailure>;
    /** Any object, type included — what a caller holding only an oid needs. */
    readonly readObject: (oid: Oid) => Effect.Effect<RawObject, ObjectNotFound | StorageFailure>;

    readonly writeTree: (
      entries: ReadonlyArray<TreeEntry>,
    ) => Effect.Effect<Oid, StorageFailure | Invalid>;
    readonly writeBlob: (data: Uint8Array) => Effect.Effect<Oid, StorageFailure>;

    /**
     * A tree with `changes` applied to `base`, written bottom-up.
     *
     * The unit a caller actually has is a path, not a tree object — this is
     * what lets an API create content without a staging area, and only the
     * directories on a changed path are read.
     */
    readonly writeFiles: (input: {
      /** Absent starts from the empty tree. */
      readonly base?: Oid;
      readonly changes: ReadonlyArray<FileChange>;
    }) => Effect.Effect<Oid, ObjectNotFound | StorageFailure | Invalid>;

    /**
     * Nested trees from a flat list of paths whose blobs already exist.
     *
     * `writeFiles` is the same shape for content a caller is holding; this is
     * for content already in the store — an index, where every entry is a
     * path and an oid and re-reading the bytes to write them back would be
     * the only cost.
     */
    readonly writePaths: (
      entries: ReadonlyArray<{
        readonly path: string;
        readonly oid: Oid;
        readonly mode: string;
      }>,
    ) => Effect.Effect<Oid, StorageFailure | Invalid>;

    readonly commit: (input: {
      readonly branch: string;
      readonly tree: Oid;
      readonly message: string;
      readonly author: Signature;
      readonly committer?: Signature;
      /** Other merge heads, recorded after the branch's current commit. */
      readonly mergeParents?: ReadonlyArray<Oid>;
      /** `undefined` = whatever the branch is now; `null` = must not exist. */
      readonly expected?: Oid | null | undefined;
    }) => Effect.Effect<Oid, RefConflict | ObjectNotFound | StorageFailure | Invalid>;

    /**
     * History from `from`, newest first, as `git log` orders it: every
     * parent followed, each commit emitted once.
     *
     * Commits that share a committer date and sit on different branches have
     * no right order — git falls back to its own queue discipline, and this
     * falls back to the oid, so the output is at least stable run to run.
     * Where dates differ, which is every real repository, the two agree.
     *
     * `firstParent` follows only each commit's first parent — `git log
     * --first-parent`. It is the right walk for replaying a branch onto
     * another, and the wrong one for anything that must not miss a commit
     * that arrived by a merge.
     */
    readonly log: (
      from: Oid,
      options?: { readonly limit?: number; readonly firstParent?: boolean },
    ) => Stream.Stream<Commit, ObjectNotFound | StorageFailure>;

    readonly branch: (input: {
      readonly name: string;
      readonly base: string;
    }) => Effect.Effect<Oid, RefConflict | Invalid | StorageFailure>;

    /** receive-pack's ref phase: hooks, then one all-or-nothing ref update. */
    readonly receive: (
      updates: ReadonlyArray<RefUpdate>,
      options?: { readonly atomic?: boolean },
    ) => Effect.Effect<ReadonlyArray<ReceiveResult>, HookRejected | StorageFailure | Invalid>;

    readonly contains: (oid: Oid) => Effect.Effect<boolean, StorageFailure>;
    /** Whether this repository borrows objects from alternates (e.g. a shared fork). */
    readonly hasAlternates: Effect.Effect<boolean, StorageFailure>;
    /** Whether `oid` is reachable from this repository's own refs or HEAD. */
    readonly isReachable: (oid: Oid) => Effect.Effect<boolean, StorageFailure>;

    /**
     * git's `ok_to_give_up`: can every want already reach a commit the client
     * has confirmed common? True is what lets negotiation say `ready` — a
     * pack cut at `common` misses nothing the client needs. False only ever
     * costs another round or a larger pack, so the walk is budgeted rather
     * than exhaustive: history deeper than the budget answers false.
     */
    readonly canServe: (
      wants: ReadonlyArray<Oid>,
      common: ReadonlyArray<Oid>,
    ) => Effect.Effect<boolean, StorageFailure>;

    /** receive-pack's object phase: ingest a packfile into the store. */
    readonly unpack: <E>(
      pack: Stream.Stream<Uint8Array, E>,
    ) => Effect.Effect<ReadonlyArray<Oid>, PackCorrupt | ObjectNotFound | StorageFailure>;

    /**
     * upload-pack's answer: a pack of everything reachable from `wants` that
     * is not reachable from `haves`. Lazy — objects are read and deflated as
     * the consumer pulls.
     */
    readonly packOf: (
      wants: ReadonlyArray<Oid>,
      haves: ReadonlyArray<Oid>,
    ) => Stream.Stream<Uint8Array, ObjectNotFound | StorageFailure | RequestLimitExceeded>;

    /**
     * The same answer with shallow options honoured, and the boundary lines
     * the client needs before the pack. One walk produces both.
     */
    readonly fetch: (
      request: FetchRequest,
    ) => Effect.Effect<FetchPlan, ObjectNotFound | StorageFailure | RequestLimitExceeded>;

    /** A pack of exactly these objects, in this order. */
    readonly packOids: (
      oids: ReadonlyArray<Oid>,
    ) => Stream.Stream<Uint8Array, ObjectNotFound | StorageFailure>;

    readonly readTag: (oid: Oid) => Effect.Effect<TagInfo, ObjectNotFound | StorageFailure>;

    /**
     * A tag ref, annotated when a message is given and lightweight otherwise —
     * the same distinction `git tag` makes, and the reason the return says
     * which object the ref points at as well as what it names.
     */
    readonly tag: (input: {
      readonly name: string;
      /** Anything resolvable: a ref, or an oid. */
      readonly target: string;
      readonly message?: string;
      readonly tagger?: Signature;
      /** Move a tag that already exists. */
      readonly force?: boolean;
    }) => Effect.Effect<
      { readonly ref: string; readonly oid: Oid; readonly target: Oid },
      RefConflict | ObjectNotFound | Invalid | StorageFailure
    >;

    readonly deleteTag: (name: string) => Effect.Effect<boolean, StorageFailure | Invalid>;

    /** `false` when the ref was not there to begin with. */
    readonly deleteRef: (
      name: string,
      expected?: Oid | null,
    ) => Effect.Effect<boolean, StorageFailure | Invalid>;

    /**
     * Point a ref at a commit. `expected` turns it into a compare-and-swap,
     * which is the difference between moving a branch and losing someone
     * else's push.
     */
    readonly setRef: (input: {
      readonly name: string;
      /** A ref or an oid. */
      readonly to: string;
      readonly expected?: Oid | null | undefined;
    }) => Effect.Effect<
      { readonly ref: string; readonly oid: Oid; readonly previous: Oid | null },
      RefConflict | ObjectNotFound | Invalid | StorageFailure
    >;

    /**
     * Every object read back and checked against its own name.
     *
     * The storage contract proves the store keeps what it was given; this
     * proves what it kept is still a git object — a different question, and
     * the only one that catches corruption underneath the port.
     */
    readonly fsck: Effect.Effect<FsckReportType, StorageFailure>;

    /**
     * Delete what no ref, and no recent reflog entry, can reach.
     *
     * Safe without a grace period only because every host serializes requests
     * per repository for as long as one is being answered — the Durable Object
     * input gate, `host/Node.ts`'s per-repository gate, which holds until the
     * response body has been written and not merely until it exists. That is
     * what keeps a collection from interleaving with the window in a push
     * between writing objects and moving the ref that makes them reachable, or
     * with the lazy read of a pack still streaming to a clone.
     *
     * The reflog is the other half: a commit a ref was reset off is protected
     * for `reflogGrace`, so recovery has something to recover from.
     *
     * Fails rather than collects when the reachability walk cannot finish: a
     * partial answer would name live objects as garbage, and `fsck` is where
     * a repository in that state gets diagnosed.
     */
    readonly gc: (options?: {
      readonly dryRun?: boolean;
      /**
       * Also write everything reachable into one pack and drop the loose
       * copies. This is what turns a repository from one stored entry per
       * object into a handful — the difference between a filesystem (or an
       * R2 bucket) holding a million keys and holding three.
       *
       * It is also the only way to collect an object that is already packed,
       * because deleting one from a pack means rewriting the pack.
       */
      readonly repack?: boolean;
      /**
       * How long an object only the reflog still names is protected, in
       * milliseconds. `0` collects those too — what purging a secret needs.
       */
      readonly reflogGrace?: number;
      /**
       * Objects that a ref may name and still not protect — the payload blobs
       * a redaction tombstone covers. Reachability would otherwise keep them
       * forever, because the tree that names them has to survive for the
       * hash chain to hold.
       */
      readonly exclude?: ReadonlySet<Oid>;
    }) => Effect.Effect<
      GcReportType,
      ObjectNotFound | StorageFailure | Invalid | RequestLimitExceeded
    >;

    /**
     * The best common ancestor of two commits — the base a three-way merge
     * is "three-way" about. `null` when the histories are unrelated.
     */
    readonly mergeBase: (
      left: Oid,
      right: Oid,
    ) => Effect.Effect<Oid | null, ObjectNotFound | StorageFailure>;

    /**
     * The tree a three-way merge would produce, and what it could not settle.
     *
     * `git merge-tree`: the merge decision without a worktree, an index, a
     * commit or a ref. `merge` is this plus a commit and a ref move, and it is
     * written that way round so the two can never disagree about what merging
     * two commits *means* — which is what a caller re-deriving a merge to check
     * somebody else's depends on.
     *
     * Deterministic given the same objects, which is the property that makes it
     * checkable: the base comes from `mergeBase` and the decision from
     * `Merge.mergeTrees`, so two replicas holding the same commits compute the
     * same tree. A replica missing objects computes a different answer or none,
     * and both readings are a refusal rather than an acceptance.
     *
     * The tree it names is *written*, as `git merge-tree` writes one: content
     * addressing makes that a no-op where the tree already exists, and where it
     * does not, what is written is an unreachable tree `gc` collects.
     */
    readonly mergeTree: (input: {
      readonly ours: Oid;
      readonly theirs: Oid;
      readonly strategy?: MergeStrategy;
    }) => Effect.Effect<
      {
        readonly base: Oid | null;
        readonly tree: Oid;
        readonly conflicts: ReadonlyArray<MergeConflict>;
      },
      ObjectNotFound | Invalid | StorageFailure
    >;

    /** Whether `descendant` can reach `ancestor`; a fast-forward is this. */
    readonly isAncestor: (
      ancestor: Oid,
      descendant: Oid,
    ) => Effect.Effect<boolean, ObjectNotFound | StorageFailure>;

    /**
     * Every commit reachable from `roots`, the commit graph only.
     *
     * What `isAncestor` asks once, offered to callers with a *list* to ask
     * about: the walk is the whole cost and it does not depend on the question,
     * so a caller holding one revision and n candidates pays for one history
     * rather than n. A commit the store does not hold ends its chain rather
     * than failing the walk — a shallow clone's ordinary shape.
     */
    readonly ancestry: (
      roots: ReadonlyArray<Oid>,
    ) => Effect.Effect<ReadonlySet<Oid>, StorageFailure>;

    /** Every path under a tree, depth-first, with the blob each names. */
    readonly listFiles: (
      tree: Oid,
      options?: { readonly prefix?: string },
    ) => Effect.Effect<ReadonlyArray<TreeFile>, ObjectNotFound | StorageFailure>;

    /** One path's entry, or `null` when the tree has no such path. */
    readonly findPath: (
      tree: Oid,
      path: string,
    ) => Effect.Effect<TreeEntry | null, ObjectNotFound | StorageFailure>;

    /** The reflog for a ref, newest last, as the stores recorded it. */
    readonly reflog: (name: string) => Effect.Effect<ReadonlyArray<ReflogEntry>, StorageFailure>;

    /**
     * Search one revision with a derived, OID-keyed bigram prefilter.
     * Candidates are always verified from the object store before becoming results.
     */
    readonly search: (input: {
      /** A ref name or oid; omitted means HEAD. */
      readonly ref?: string | undefined;
      readonly pattern: string;
      readonly path?: string | undefined;
      readonly fixed?: boolean | undefined;
      readonly ignoreCase?: boolean | undefined;
      readonly maxMatches?: number | undefined;
      readonly signal?: AbortSignal | undefined;
    }) => Effect.Effect<Search.SearchResult, ObjectNotFound | StorageFailure | Invalid>;

    /** A commit object with any number of parents — a merge has two. */
    readonly commitTree: (input: {
      readonly tree: Oid;
      readonly parents: ReadonlyArray<Oid>;
      readonly message: string;
      /**
       * The message as bytes, for a caller copying one it did not write.
       *
       * A replay — a rebase, a cherry-pick — carries somebody else's message
       * forward, and a message is bytes: handed the decoded string alone, a
       * Latin-1 message came back as U+FFFD and the new commit said something
       * its author had not. `CommitInfo.raw` is what this takes, and it is
       * absent on every message that survives a decode.
       */
      readonly raw?: Uint8Array;
      readonly author: Signature;
      readonly committer?: Signature;
    }) => Effect.Effect<Oid, StorageFailure>;

    /**
     * Three-way merge of two commits.
     *
     * Reports rather than throws: a conflict is an outcome a caller acts on,
     * not a failure. When `into` is given and the merge succeeds, that ref is
     * moved with a compare-and-swap, so a merge that raced another push loses
     * cleanly instead of overwriting it.
     */
    readonly merge: (input: {
      /** Refs or oids. */
      readonly ours: string;
      readonly theirs: string;
      readonly author: Signature;
      readonly message?: string;
      readonly strategy?: MergeStrategy;
      /** The ref to move on success; absent computes the merge and stops. */
      readonly into?: string;
      /**
       * What `into` held when the *caller* judged this write, if it judged one.
       *
       * Read at write time instead, the swap compares the ref's value against
       * itself and cannot fail — so a push landing while the merge was being
       * computed was silently overwritten, and a write the boundary had judged
       * a fast-forward became one that drops commits.
       */
      readonly expected?: Oid | null | undefined;
      /** A fast-forward is the default when history allows one. */
      readonly noFastForward?: boolean;
    }) => Effect.Effect<MergeOutcome, RefConflict | ObjectNotFound | Invalid | StorageFailure>;
  }
>()("git/Repository") {}

/** Hooks as a service, rather than a mutable registry on the server instance. */
export class Hooks extends Context.Service<
  Hooks,
  {
    readonly preReceive: (updates: ReadonlyArray<RefUpdate>) => Effect.Effect<void, HookRejected>;
    readonly update: (update: RefUpdate) => Effect.Effect<void, HookRejected>;
    readonly postReceive: (results: ReadonlyArray<ReceiveResult>) => Effect.Effect<void>;
  }
>()("git/Hooks") {}

/**
 * Every one of these, in order, as one.
 *
 * `Hooks` is a single service, so a host that wants two things to happen after
 * a push — deliver a webhook *and* forward to a mirror — cannot provide two
 * layers and hope. Refusals short-circuit, because a refusal is an answer and
 * the rest of the chain has nothing to add to it; `postReceive` runs all of
 * them, because it cannot refuse anything and one silent receiver must not
 * cost the next one its notification.
 */
export const hooksAll = (all: ReadonlyArray<Hooks["Service"]>): Hooks["Service"] => ({
  preReceive: (updates) =>
    Effect.forEach(all, (hooks) => hooks.preReceive(updates), { discard: true }),
  update: (update) => Effect.forEach(all, (hooks) => hooks.update(update), { discard: true }),
  postReceive: (results) =>
    Effect.forEach(all, (hooks) => hooks.postReceive(results).pipe(Effect.ignoreCause), {
      discard: true,
    }),
});

/** No-op hooks, which is what a server without policy wants. */
export const hooksNoop = Layer.succeed(Hooks, {
  preReceive: () => Effect.void,
  update: () => Effect.void,
  postReceive: () => Effect.void,
});

/**
 * A `RefUpdate` under construction: the same contract, writable, so a caller
 * can decide field by field whether `expected` participates — the store reads
 * an absent `expected` as "don't care".
 */
type RefUpdateDraft = {
  name: string;
  value: Oid | null;
  expected?: Oid | null | undefined;
  reason?: string;
};

export const layer = Layer.effect(
  Repository,
  Effect.gen(function* () {
    const objects = yield* ObjectStore;
    const refs = yield* RefStore;
    const hooks = yield* Hooks;
    const packs = yield* PackStore;
    const indexed = yield* Search.SearchIndex;

    const readTyped = <A>(
      oid: Oid,
      type: "commit" | "tree" | "tag",
      parse: (data: Uint8Array) => Result.Result<A, Invalid>,
    ) =>
      objects.read(oid).pipe(
        Effect.flatMap((object) =>
          object.type === type
            ? Effect.fromResult(parse(object.data)).pipe(
                // A malformed object is indistinguishable from a missing one as
                // far as a caller can act on it.
                Effect.mapError(() => new ObjectNotFound({ oid })),
              )
            : Effect.fail(new ObjectNotFound({ oid })),
        ),
      );

    const readCommit = (oid: Oid) => readTyped(oid, "commit", parseCommit);
    const revisionReader = {
      readObject: objects.read,
      readCommit,
      readTag: (oid: Oid) => readTyped(oid, "tag", parseTag),
    };
    const readHistoryCommit = Effect.fn("Repository.readHistoryCommit")(function* (oid: Oid) {
      const commit = yield* readCommit(oid);
      return (yield* refs.shallow).has(oid) ? { ...commit, parents: [] } : commit;
    });

    const readTreeEntries = (oid: Oid) =>
      oid === EMPTY_TREE_OID
        ? Effect.succeed<ReadonlyArray<TreeEntry>>([])
        : readTyped(oid, "tree", parseTree);

    /**
     * The tree object itself, with no opinion about what is in it.
     *
     * The checks live in `writeTree` rather than here because they are checks
     * on what a *caller* asked for. A rewrite passes the whole directory —
     * every untouched sibling read back out of the base tree along with the
     * one entry that changed — so validating at this level would judge history
     * the caller never touched and cannot fix: one entry git itself tolerates,
     * say a `100664` that arrived through `receive-pack`, would fail every
     * later commit, merge and rebase that goes anywhere near its directory.
     */
    const storeTree = (entries: ReadonlyArray<TreeEntry>) =>
      objects.write({ type: "tree", data: encodeTree(entries) });

    const writeTree = Effect.fn("Repository.writeTree")(function* (
      entries: ReadonlyArray<TreeEntry>,
    ) {
      // `writeFiles` validates the paths it is given; this is the other way
      // in — the JSON tree endpoint hands entries straight here — and a
      // tree naming `.git`, `..` or two entries with one name is one git
      // will fetch and then refuse to check out.
      const seen = new Set<string>();
      for (const entry of entries) {
        if (entry.name === "" || entry.name.includes("/")) {
          return yield* new Invalid({ field: "name", reason: `bad tree entry '${entry.name}'` });
        }
        if (entry.name === "." || entry.name === ".." || isUnsafeGitSegment(entry.name)) {
          return yield* new Invalid({ field: "name", reason: `'${entry.name}' is not content` });
        }
        // Judged on the bytes that will be written, not on the decode: two
        // names whose bytes differ are two entries, even when both decode
        // to the same U+FFFD spelling.
        const key = entry.raw === undefined ? entry.name : String.fromCharCode(...entry.raw);
        if (seen.has(key)) {
          return yield* new Invalid({ field: "name", reason: `duplicate entry '${entry.name}'` });
        }
        seen.add(key);
        if (!isTree(entry.mode) && !isFileMode(entry.mode)) {
          return yield* new Invalid({
            field: "mode",
            reason: `unsupported mode '${entry.mode}'`,
          });
        }
      }
      return yield* storeTree(entries);
    });

    const segmentsOf = (path: string) => Effect.fromResult(pathSegments(path));

    /**
     * The write is bottom-up because a tree names its children by oid: a
     * directory cannot be written until every directory inside it has been.
     * Only directories on a changed path are ever read.
     */
    const writeFiles = Effect.fn("Repository.writeFiles")(function* (input: {
      readonly base?: Oid;
      readonly changes: ReadonlyArray<FileChange>;
    }) {
      if (input.changes.length > 50_000) {
        return yield* new Invalid({
          field: "changes",
          reason: "too many file changes in one commit",
        });
      }
      /** Keyed by directory prefix; `""` is the root. */
      const directories = new Map<string, Map<string, TreeEntry>>();
      /** Depth of each loaded directory prefix, avoiding O(N) splits during sort. */
      const depths = new Map<string, number>();
      /** Secondary index for non-UTF8 (`raw`) entries per directory, making `keyIn` O(1). */
      const rawIndexes = new Map<Map<string, TreeEntry>, Map<string, string[]>>();

      const keyOf = (entry: TreeEntry): string =>
        entry.raw === undefined ? entry.name : `\0${String.fromCharCode(...entry.raw)}`;

      const keyIn = (entries: Map<string, TreeEntry>, name: string) =>
        Effect.suspend(() => {
          if (entries.has(name)) return Effect.succeed(name);
          const matches = rawIndexes.get(entries)?.get(name);
          if (matches === undefined || matches.length === 0) return Effect.succeed(name);
          if (matches.length > 1) {
            return Effect.fail(
              new Invalid({
                field: "path",
                reason: `'${name}' names ${matches.length} entries whose bytes differ`,
              }),
            );
          }
          return Effect.succeed(matches[0]!);
        });

      /** The bytes an existing entry was stored under, kept across a rewrite. */
      const identityOf = (entries: Map<string, TreeEntry>, key: string) => entries.get(key)?.raw;

      const load = (prefix: string, oid: Oid | null, dirDepth: number) =>
        Effect.gen(function* () {
          const cached = directories.get(prefix);
          if (cached !== undefined) return cached;

          const entries = new Map<string, TreeEntry>();
          let rawIndex: Map<string, string[]> | undefined;
          if (oid !== null) {
            for (const entry of yield* readTreeEntries(oid)) {
              const k = keyOf(entry);
              entries.set(k, entry);
              if (entry.raw !== undefined) {
                rawIndex ??= new Map();
                const list = rawIndex.get(entry.name) ?? [];
                list.push(k);
                rawIndex.set(entry.name, list);
              }
            }
          }
          if (rawIndex !== undefined) rawIndexes.set(entries, rawIndex);
          directories.set(prefix, entries);
          depths.set(prefix, dirDepth);
          return entries;
        });

      yield* load("", input.base ?? null, 0);

      /** Walk to a directory, reading (or inventing) each level on the way. */
      const directoryFor = (segments: ReadonlyArray<string>) =>
        Effect.gen(function* () {
          let prefix = "";
          let current = directories.get("")!;
          for (let index = 0; index < segments.length; index++) {
            const segment = segments[index]!;
            const next = prefix === "" ? segment : `${prefix}/${segment}`;
            if (!directories.has(next)) {
              const entry = current.get(yield* keyIn(current, segment));
              yield* load(
                next,
                entry !== undefined && isTree(entry.mode) ? entry.oid : null,
                index + 1,
              );
            }
            current = directories.get(next)!;
            prefix = next;
          }
          return current;
        });

      const forgetDirectory = (prefix: string) => {
        if (!directories.has(prefix)) return;
        directories.delete(prefix);
        depths.delete(prefix);
        const childPrefix = `${prefix}/`;
        for (const loaded of directories.keys()) {
          if (loaded.startsWith(childPrefix)) {
            directories.delete(loaded);
            depths.delete(loaded);
          }
        }
      };

      for (const change of input.changes) {
        const segments = yield* segmentsOf(change.path);
        const name = segments.at(-1)!;
        const parent = yield* directoryFor(segments.slice(0, -1));
        const full = segments.join("/");

        if (change.content === null && change.oid === undefined) {
          parent.delete(yield* keyIn(parent, name));
          forgetDirectory(full);
          continue;
        }

        const mode = change.mode ?? "100644";
        if (!isFileMode(mode)) {
          return yield* new Invalid({ field: "mode", reason: `unsupported file mode '${mode}'` });
        }
        const oid =
          change.oid ??
          (yield* objects.write({ type: "blob", data: change.content ?? new Uint8Array(0) }));
        const key = yield* keyIn(parent, name);
        const raw = identityOf(parent, key);
        parent.delete(key);
        parent.set(key, raw === undefined ? { mode, name, oid } : { mode, name, oid, raw });
        forgetDirectory(full);
      }

      const prefixes = [...directories.keys()].sort(
        (left, right) => (depths.get(right) ?? 0) - (depths.get(left) ?? 0),
      );

      let root = EMPTY_TREE_OID;
      for (const prefix of prefixes) {
        const entries = [...directories.get(prefix)!.values()];

        if (prefix === "") {
          // `storeTree`, not `writeTree`: every change above was checked as it
          // was applied — its path by `segmentsOf`, its mode by `isFileMode`,
          // its name against the others by the map it went into — and what is
          // left in here beside it is the base tree's own entries, which are
          // not this caller's to answer for.
          root = yield* storeTree(entries);
          continue;
        }

        const slash = prefix.lastIndexOf("/");
        const parent = directories.get(slash === -1 ? "" : prefix.slice(0, slash))!;
        const name = slash === -1 ? prefix : prefix.slice(slash + 1);

        // git has no empty directories: one whose last entry went away is
        // dropped from its parent rather than written. Only if the parent
        // still calls it a directory, though — a change may have written a
        // file over the name since, and that file is what the caller meant.
        const key = yield* keyIn(parent, name);
        if (entries.length === 0) {
          const existing = parent.get(key);
          if (existing !== undefined && isTree(existing.mode)) parent.delete(key);
        } else {
          // As above: a directory whose name is not valid UTF-8 keeps its
          // bytes, or every file beneath it moves to a renamed path.
          const raw = identityOf(parent, key);
          parent.delete(key);
          const entry = { mode: TREE_MODE, name, oid: yield* storeTree(entries) };
          parent.set(key, raw === undefined ? entry : { ...entry, raw });
        }
      }

      return root;
    });

    const readBlobAt = (oid: Oid) =>
      objects
        .read(oid)
        .pipe(
          Effect.flatMap((object) =>
            object.type === "blob"
              ? Effect.succeed(object.data)
              : Effect.fail(new ObjectNotFound({ oid })),
          ),
        );

    // Immutable blob OIDs make this append-only cache safe. It is disposable:
    // losing a Repository instance merely makes the next query cold.
    const searchIndex = indexed.index;

    /** The tree a search revision names, without making routes read stores. */
    const searchTree = (oid: Oid) => treeAt(revisionReader, oid);

    const listFilesOf = Effect.fn("Repository.listFiles")(function* (
      tree: Oid,
      options?: { readonly prefix?: string },
    ) {
      const MAX_TREE_FILES = 100_000;
      const MAX_TREE_DEPTH = 128;
      const MAX_TREE_PATH_BYTES = 32 * 1024 * 1024;
      const files: TreeFile[] = [];
      let totalPathBytes = 0;
      // Depth-first with an explicit stack rather than recursion: a deep tree
      // is data, and data should not size the call stack.
      const stack: Array<{ oid: Oid; prefix: string; depth: number }> = [
        { oid: tree, prefix: options?.prefix ?? "", depth: 0 },
      ];

      while (stack.length > 0) {
        const { depth, oid, prefix } = stack.pop()!;
        if (depth > MAX_TREE_DEPTH) return yield* new ObjectNotFound({ oid });
        for (const entry of yield* readTreeEntries(oid)) {
          const path = prefix === "" ? entry.name : `${prefix}/${entry.name}`;
          totalPathBytes += path.length;
          if (files.length >= MAX_TREE_FILES || totalPathBytes > MAX_TREE_PATH_BYTES) {
            return yield* new ObjectNotFound({ oid: tree });
          }
          if (isTree(entry.mode)) stack.push({ oid: entry.oid, prefix: path, depth: depth + 1 });
          else files.push({ path, mode: entry.mode, oid: entry.oid });
        }
      }

      return files.sort((left, right) => left.path.localeCompare(right.path));
    });

    /** Every commit reachable from `roots`, the commit graph only. */
    const ancestry = (roots: ReadonlyArray<Oid>) =>
      Effect.gen(function* () {
        const seen = new Set<Oid>();
        const stack = [...roots];
        while (stack.length > 0) {
          const oid = stack.pop()!;
          if (seen.has(oid)) continue;
          seen.add(oid);
          const commit = yield* readHistoryCommit(oid).pipe(
            Effect.map((value): CommitInfo | null => value),
            // A history that runs into a missing commit is a shallow clone's
            // normal shape, not a failure to walk.
            Effect.catchTag("ObjectNotFound", () => Effect.succeed(null)),
          );
          // Appended one at a time rather than spread. A commit object states
          // its own parents, and a client can write as many as it likes: past
          // the argument limit — which is around a hundred thousand — the
          // spread throws a `RangeError`, so one crafted commit took out every
          // walk that met it, `gc` and merge-base included.
          if (commit !== null) for (const parent of commit.parents) stack.push(parent);
        }
        return seen;
      });

    /**
     * Candidates are common ancestors that no other common ancestor can
     * reach — without that filter every shared commit back to the root
     * qualifies, and the "base" of a three-way merge would be the wrong one.
     */
    const mergeBase = Effect.fn("Repository.mergeBase")(function* (
      leftRevision: Oid,
      rightRevision: Oid,
    ) {
      const left = yield* commitAt(revisionReader, leftRevision);
      const right = yield* commitAt(revisionReader, rightRevision);
      if (left === right) return left;

      const leftSide = yield* ancestry([left]);
      if (leftSide.has(right)) return right;
      const rightSide = yield* ancestry([right]);
      if (rightSide.has(left)) return left;

      const shared = [...rightSide].filter((oid) => leftSide.has(oid));
      if (shared.length === 0) return null;

      /**
       * Anything strictly behind another shared commit is not the best base.
       *
       * One walk over the shared set, not a full `ancestry()` per member: the
       * old shape read the whole history again for every commit the two sides
       * had in common, so a merge of two long-lived branches re-read the
       * object store thousands of times over.
       *
       * One pass is enough because `shared` is closed under parents — both
       * sides come from `ancestry()`, which follows every parent — so a
       * commit with any shared child is marked by this loop when that child
       * is visited, and no propagation step can add to it.
       */
      const sharedSet = new Set(shared);
      const behind = new Set<Oid>();
      for (const oid of shared) {
        const commit = yield* readHistoryCommit(oid).pipe(
          Effect.map((value): CommitInfo | null => value),
          Effect.catchTag("ObjectNotFound", () => Effect.succeed(null)),
        );
        if (commit === null) continue;
        // Only the parents need marking: a parent that is itself shared is
        // visited by this same loop, so its own parents are marked there.
        for (const parent of commit.parents) {
          if (sharedSet.has(parent)) behind.add(parent);
        }
      }

      return shared.find((oid) => !behind.has(oid)) ?? shared[0] ?? null;
    });

    /**
     * The merge decision itself: a base, a tree, and what could not be settled.
     *
     * `merge` is this plus a commit and a ref move. Written this way round
     * because a caller that re-derives a merge to *check* one — the policy
     * boundary judging a queue candidate — must compute the same tree the merge
     * verb would, and two implementations of the three-way decision would drift
     * exactly where a drift is hardest to notice.
     *
     * The two early returns are optimizations and not special cases: where the
     * base is one of the sides, `Merge.mergeTrees` takes every changed path from
     * the side that moved, whatever the strategy, which is the tree named here
     * without flattening three trees to find out.
     */
    const mergeTree = Effect.fn("Repository.mergeTree")(function* (input: {
      readonly ours: Oid;
      readonly theirs: Oid;
      readonly strategy?: MergeStrategy;
    }) {
      const ours = yield* commitAt(revisionReader, input.ours);
      const theirs = yield* commitAt(revisionReader, input.theirs);
      const base = yield* mergeBase(ours, theirs);
      const empty: ReadonlyArray<MergeConflict> = [];

      // Already contained: there is nothing of theirs we do not have.
      if (base === theirs) {
        return { base, tree: (yield* readCommit(ours)).tree, conflicts: empty };
      }
      // Ours is an ancestor of theirs, so their tree stands whole.
      if (base === ours) {
        return { base, tree: (yield* readCommit(theirs)).tree, conflicts: empty };
      }

      const flatten = (tree: Oid) =>
        Effect.gen(function* () {
          const map = new Map<string, TreeFile>();
          for (const file of yield* listFilesOf(tree)) map.set(file.path, file);
          return map;
        });

      const baseFiles =
        base === null
          ? new Map<string, TreeFile>()
          : yield* flatten((yield* readCommit(base)).tree);
      const ourTree = (yield* readCommit(ours)).tree;
      const ourFiles = yield* flatten(ourTree);
      const theirFiles = yield* flatten((yield* readCommit(theirs)).tree);

      // The walk itself is `Merge.mergeTrees`, shared with `Rebase` — the
      // treesame rules and the conflict taxonomy exist exactly once.
      const { changes, conflicts } = yield* mergeTrees({
        base: baseFiles,
        ours: ourFiles,
        theirs: theirFiles,
        strategy: input.strategy ?? "recursive",
        read: readBlobAt,
      });

      return { base, tree: yield* writeFiles({ base: ourTree, changes }), conflicts };
    });

    /**
     * Two phases under one budget, both reading commit frontiers with
     * bounded concurrency rather than one storage round-trip per commit.
     *
     * Phase one walks each want down to the confirmed common set — wants
     * share the budget but not the visited set, since a shared set would
     * let one want's early exit hide the path another want needed. A want
     * that forked *below* a common commit never meets the set itself, so
     * phase two expands `covered` down the common commits' own history —
     * an ancestor of common is reachable from the client's haves, so
     * bottoming out there covers the want just as well (git propagates its
     * COMMON flag the same way) — and retries only the wants phase one
     * missed. Budget exhaustion anywhere answers false, which costs
     * another round or a larger pack, never a wrong one.
     */
    const canServe = Effect.fn("Repository.canServe")(function* (
      wants: ReadonlyArray<Oid>,
      common: ReadonlyArray<Oid>,
    ) {
      if (common.length === 0) return false;
      const uniqueWants = [...new Set(wants)];
      const covered = new Set<Oid>(common);
      let budget = 4096;
      const shallow = yield* refs.shallow;
      const linksCache = new Map<Oid, ReadonlyArray<Oid>>();

      const linksOf = (frontier: ReadonlyArray<Oid>) =>
        Effect.forEach(
          frontier,
          (oid) => {
            const cached = linksCache.get(oid);
            if (cached !== undefined) return Effect.succeed(cached);
            return objects.read(oid).pipe(
              Effect.map((object): ReadonlyArray<Oid> => {
                if (object.type === "commit") {
                  if (shallow.has(oid)) return [];
                  const parsed = parseCommit(object.data);
                  return parsed._tag === "Success" ? [...new Set(parsed.success.parents)] : [];
                }
                if (object.type === "tag") {
                  const parsed = parseTag(object.data);
                  return parsed._tag === "Success" ? [parsed.success.object] : [];
                }
                return [];
              }),
              Effect.catchTag("ObjectNotFound", () => Effect.succeed<ReadonlyArray<Oid>>([])),
              Effect.tap((links) =>
                Effect.sync(() => {
                  linksCache.set(oid, links);
                }),
              ),
            );
          },
          { concurrency: 16 },
        );

      const reaches = (want: Oid) =>
        Effect.gen(function* () {
          const seen = new Set<Oid>();
          let frontier: Oid[] = [want];
          while (frontier.length > 0) {
            const layer: Oid[] = [];
            for (const oid of frontier) {
              if (seen.has(oid)) continue;
              seen.add(oid);
              if (covered.has(oid)) return true;
              layer.push(oid);
            }
            budget -= layer.length;
            if (budget < 0) return false;

            const next: Oid[] = [];
            for (const links of yield* linksOf(layer)) {
              for (const parent of links) next.push(parent);
            }
            frontier = next;
          }
          return false;
        });

      const expandCovered = Effect.gen(function* () {
        let frontier: Oid[] = [...common];
        while (frontier.length > 0) {
          budget -= frontier.length;
          if (budget < 0) return;
          const next: Oid[] = [];
          for (const links of yield* linksOf(frontier)) {
            for (const parent of links) {
              if (covered.has(parent)) continue;
              covered.add(parent);
              next.push(parent);
            }
          }
          frontier = next;
        }
      });

      const missed: Oid[] = [];
      for (const want of uniqueWants) {
        if (!(yield* reaches(want))) missed.push(want);
      }
      if (missed.length === 0) return true;
      if (budget <= 0) return false;

      yield* expandCovered;
      for (const want of missed) {
        if (budget <= 0) return false;
        if (!(yield* reaches(want))) return false;
      }
      return true;
    });

    const writePaths = Effect.fn("Repository.writePaths")(function* (
      entries: ReadonlyArray<{ readonly path: string; readonly oid: Oid; readonly mode: string }>,
    ) {
      /** Directory prefix -> its entries, filled in as paths are placed. */
      const directories = new Map<string, Map<string, TreeEntry>>([["", new Map()]]);

      const directoryAt = (prefix: string) => {
        let existing = directories.get(prefix);
        if (existing !== undefined) return existing;
        existing = new Map();
        directories.set(prefix, existing);
        return existing;
      };

      for (const entry of entries) {
        // The same rules `writeFiles` applies: these paths come from an index,
        // and an index is a file on disk that something else may have written.
        const segments = yield* segmentsOf(entry.path);
        const name = segments.at(-1)!;
        if (!isFileMode(entry.mode)) {
          return yield* new Invalid({
            field: "mode",
            reason: `unsupported file mode '${entry.mode}'`,
          });
        }
        // Every level, not just the one holding the file: a directory with no
        // direct file child was never registered, so the bottom-up pass below
        // never wrote it and never linked it into its parent — and everything
        // beneath it vanished from the commit with no error.
        let prefix = "";
        for (const segment of segments.slice(0, -1)) {
          prefix = prefix === "" ? segment : `${prefix}/${segment}`;
          directoryAt(prefix);
        }
        directoryAt(segments.slice(0, -1).join("/")).set(name, {
          mode: entry.mode,
          name,
          oid: entry.oid,
        });
      }

      const depth = (prefix: string) => (prefix === "" ? 0 : prefix.split("/").length);
      const prefixes = [...directories.keys()].sort((left, right) => depth(right) - depth(left));

      let root = EMPTY_TREE_OID;
      for (const prefix of prefixes) {
        const contents = [...directories.get(prefix)!.values()];
        if (prefix === "") {
          root = yield* writeTree(contents);
          continue;
        }
        const slash = prefix.lastIndexOf("/");
        const name = slash === -1 ? prefix : prefix.slice(slash + 1);
        const parent = directoryAt(slash === -1 ? "" : prefix.slice(0, slash));
        if (contents.length === 0) parent.delete(name);
        else parent.set(name, { mode: TREE_MODE, name, oid: yield* writeTree(contents) });
      }

      return root;
    });

    const closure = (
      wants: ReadonlyArray<Oid>,
      haves: ReadonlyArray<Oid>,
      clientShallow?: ReadonlySet<Oid>,
      exclude?: ReadonlySet<Oid>,
    ) =>
      Effect.gen(function* () {
        // What the client has is walked tolerantly: a `have` can reference
        // history this repository never saw, and that is not an error.
        const boundary = yield* refs.shallow;
        const excluded = new Set(
          (yield* reachable(objects, haves, {
            ignoreMissing: true,
            boundary: new Set([...boundary, ...(clientShallow ?? [])]),
          })).seen,
        );
        // Redacted payloads join the set the walk steps over. Still strict
        // about everything else: a missing object nobody accounted for is
        // corruption, and answering a fetch as though it were not would hand
        // the client a pack it cannot check.
        for (const oid of exclude ?? []) excluded.add(oid);
        return (yield* reachable(objects, wants, {
          ignoreMissing: false,
          skip: excluded,
          boundary,
        })).order;
      });

    /**
     * The objects a set of commits needs, without descending into what the
     * client already has.
     *
     * Blobs are never read: a tree entry's mode says whether it is a subtree,
     * so the only objects opened here are the trees that have to be walked.
     */
    const objectsOf = (commits: ReadonlyArray<Oid>, skip: ReadonlySet<Oid>) =>
      Effect.gen(function* () {
        const budget = yield* TraversalBudget.current;
        yield* budget.spend(commits.length);
        const seen = new Set<Oid>(skip);
        const order: Oid[] = [];
        const take = (oid: Oid): boolean => {
          if (seen.has(oid)) return false;
          seen.add(oid);
          order.push(oid);
          return true;
        };

        for (const oid of commits) {
          if (!take(oid)) continue;
          const commit = yield* readCommit(oid);

          yield* budget.spend(1);
          const stack: Oid[] = [commit.tree];
          while (stack.length > 0) {
            const treeOid = stack.pop()!;
            if (!take(treeOid)) continue;
            const entries = yield* readTreeEntries(treeOid);
            yield* budget.spend(entries.length);
            for (const entry of entries) {
              // A gitlink names a commit in another repository entirely.
              if (isGitlink(entry.mode)) continue;
              if (isTree(entry.mode)) stack.push(entry.oid);
              else take(entry.oid);
            }
          }
        }

        return order;
      });

    /**
     * Which commits a fetch may send, and where history is cut.
     *
     * A shallow request is a walk with a stop condition — depth, age, or
     * another ref's history — and the commits whose parents the stop condition
     * removed are exactly the new boundary the client must record. Doing it in
     * one pass matters: the boundary lines go out before the pack, so a second
     * walk would be the same work twice.
     */
    const fetchPlan = Effect.fn("Repository.fetch")(function* (input: FetchRequest) {
      const budget = yield* TraversalBudget.current;
      const clientShallow = new Set(input.clientShallow ?? []);
      const serverShallow = yield* refs.shallow;
      const deepening =
        input.depth !== undefined || input.since !== undefined || (input.notRefs?.length ?? 0) > 0;

      if (!deepening) {
        const order = yield* closure(input.wants, input.haves, clientShallow, input.exclude);
        const included = new Set(order);
        return {
          shallow: [...serverShallow].filter((oid) => included.has(oid) && !clientShallow.has(oid)),
          unshallow: [],
          oids: order,
        };
      }

      // `deepen-not <ref>`: deduplicate tips and walk commits only once.
      const blocked = new Set<Oid>();
      const uniqueNotRefs = [...new Set(input.notRefs ?? [])];
      yield* budget.spend(uniqueNotRefs.length);
      const blockedStack: Oid[] = [];
      for (const name of uniqueNotRefs) {
        const oid = yield* refs.resolve(name);
        if (oid !== null && !blocked.has(oid)) blockedStack.push(oid);
      }
      while (blockedStack.length > 0) {
        const oid = blockedStack.pop()!;
        if (blocked.has(oid)) continue;
        blocked.add(oid);
        if (serverShallow.has(oid)) continue;
        const commit = yield* readCommit(oid).pipe(
          Effect.map((c): CommitInfo | null => c),
          Effect.catchTag("ObjectNotFound", () => Effect.succeed(null)),
        );
        if (commit === null) continue;
        yield* budget.spend(commit.parents.length);
        for (const parent of commit.parents) {
          if (!blocked.has(parent)) blockedStack.push(parent);
        }
      }

      const tagged: Oid[] = [];
      const wants: Oid[] = [];
      const unwalkable: Oid[] = [];
      const uniqueInputWants = [...new Set(input.wants)];
      yield* budget.spend(uniqueInputWants.length);
      for (const want of uniqueInputWants) {
        let current = want;
        let object = yield* objects.read(current);
        while (object.type === "tag") {
          tagged.push(current);
          const tag = yield* Effect.fromResult(parseTag(object.data)).pipe(
            Effect.mapError(() => new ObjectNotFound({ oid: current })),
          );
          yield* budget.spend(1);
          current = tag.object;
          object = yield* objects.read(current);
        }
        if (object.type === "commit") wants.push(current);
        else unwalkable.push(current);
      }

      const since = input.since?.getTime();
      const commitDates = new Map<Oid, number>();
      const depths = new Map<Oid, number>();
      const boundary = new Set<Oid>();
      const order: Oid[] = [];
      const queue: Array<{ readonly oid: Oid; readonly depth: number }> = wants.map((oid) => ({
        oid,
        depth: 1,
      }));

      yield* budget.spend(wants.length);
      for (let cursor = 0; cursor < queue.length; cursor++) {
        const { depth, oid } = queue[cursor]!;
        if (blocked.has(oid)) continue;

        const already = depths.get(oid);
        if (already !== undefined && already <= depth) continue;
        if (already === undefined) order.push(oid);
        depths.set(oid, depth);

        const commit = yield* readCommit(oid);
        commitDates.set(oid, commit.committer.at.getTime());
        const atLimit = input.depth !== undefined && depth >= input.depth;

        let cut = serverShallow.has(oid);
        const uniqueParents =
          commit.parents.length <= 1 ? commit.parents : [...new Set(commit.parents)];
        yield* budget.spend(uniqueParents.length);
        for (const parent of uniqueParents) {
          if (serverShallow.has(oid) || atLimit || blocked.has(parent)) {
            cut = true;
            continue;
          }
          if (since !== undefined) {
            let parentTime = commitDates.get(parent);
            if (parentTime === undefined) {
              parentTime = (yield* readCommit(parent)).committer.at.getTime();
              commitDates.set(parent, parentTime);
            }
            if (parentTime < since) {
              cut = true;
              continue;
            }
          }
          queue.push({ oid: parent, depth: depth + 1 });
        }

        if (cut) boundary.add(oid);
        else boundary.delete(oid);
      }

      const excluded = new Set(
        (yield* reachable(objects, input.haves, {
          ignoreMissing: true,
          boundary: new Set([...serverShallow, ...clientShallow]),
        })).seen,
      );
      // The same absences the shallow path steps over. Dropping `exclude`
      // here meant a `deepen`/`deepen-since`/`deepen-not` fetch that reached a
      // redacted event's tree put the deleted blob into the plan, and the pack
      // writer then failed on an object the tombstone accounts for.
      for (const oid of input.exclude ?? []) excluded.add(oid);

      const loose =
        unwalkable.length === 0
          ? []
          : (yield* reachable(objects, unwalkable, { ignoreMissing: false, skip: excluded })).order;

      return {
        // Only boundaries the client does not already record are news to it.
        shallow: [...boundary].filter((oid) => !clientShallow.has(oid)),
        // A commit the client had as a boundary and whose parents are in this
        // pack is no longer one.
        unshallow: [...clientShallow].filter((oid) => depths.has(oid) && !boundary.has(oid)),
        oids: [...new Set([...tagged, ...loose, ...(yield* objectsOf(order, excluded))])].filter(
          (oid) => !excluded.has(oid),
        ),
      };
    });

    return Repository.of({
      refs: refs.list("refs/"),
      resolve: refs.resolve,
      readRef: refs.read,
      head: refs.head,
      setHead: refs.setHead,
      shallow: refs.shallow,
      updateShallow: refs.updateShallow,

      readCommit,
      readHistoryCommit,
      readTree: readTreeEntries,
      readObject: objects.read,
      readBlob: (oid) =>
        objects
          .read(oid)
          .pipe(
            Effect.flatMap((object) =>
              object.type === "blob"
                ? Effect.succeed(object.data)
                : Effect.fail(new ObjectNotFound({ oid })),
            ),
          ),

      writeTree,
      writePaths,
      writeBlob: (data) => objects.write({ type: "blob", data }),
      writeFiles,

      commit: Effect.fn("Repository.commit")(
        function* ({ author, branch, committer, expected, mergeParents = [], message, tree }) {
          if (tree !== EMPTY_TREE_OID) {
            yield* readTreeEntries(tree);
          }

          const ref = branch.startsWith("refs/") ? branch : `refs/heads/${branch}`;
          const parent = yield* refs.read(ref);
          // The parent encoded below and the value tested by the swap must
          // agree. A ref moving to a previously mismatched expectation during
          // the object write must not publish a commit that skips that parent.
          if (expected !== undefined && parent !== expected) {
            return yield* new RefConflict({ ref, expected, actual: parent });
          }

          if (mergeParents.length > 0 && parent === null) {
            return yield* new Invalid({
              field: "merge",
              reason: "a merge requires an existing branch commit",
            });
          }
          for (const mergeParent of mergeParents) yield* readCommit(mergeParent);
          // Reads may treat the empty tree as virtual, but an acknowledged
          // on-disk commit must remain valid to stock Git. Finish the tree's
          // durable write before writing the commit or publishing its ref.
          if (tree === EMPTY_TREE_OID) yield* storeTree([]);
          const oid = yield* objects.write({
            type: "commit",
            data: encodeCommit({
              tree,
              parents: [...new Set(parent === null ? [] : [parent, ...mergeParents])],
              author,
              committer: committer ?? author,
              message,
            }),
          });

          const [result] = yield* refs.apply([
            {
              name: ref,
              value: oid,
              expected: expected === undefined ? parent : expected,
              reason: `commit: ${message.split("\n")[0]}`,
            },
          ]);

          if (result === undefined || !result.applied) {
            return yield* new RefConflict({
              ref,
              expected: expected === undefined ? parent : expected,
              actual: result?.current ?? null,
            });
          }

          return oid;
        },
        // Retry a lost race from a fresh parent read. A pinned expectation is
        // retained on every attempt; an unpinned call follows the current tip.
        Effect.retry({
          while: (error) => error._tag === "RefConflict",
          times: 3,
          schedule: Schedule.exponential("10 millis"),
        }),
      ),

      log: (from, options) =>
        Stream.flatMap(Stream.fromEffect(commitAt(revisionReader, from)), (start) => {
          if (options?.firstParent === true) {
            return Stream.paginate(start, (oid) =>
              readHistoryCommit(oid).pipe(
                Effect.map(
                  (commit) =>
                    [[{ ...commit, oid }], Option.fromNullishOr(commit.parents[0])] as const,
                ),
              ),
            ).pipe(options.limit === undefined ? (self) => self : Stream.take(options.limit));
          }

          /**
           * A frontier ordered by committer date, not a queue.
           *
           * Following every parent means the walk reaches the same commit by
           * several routes and reaches old commits on one side before newer
           * ones on the other. Emitting in arrival order would interleave the
           * two sides by shape of the graph rather than by time, which is not
           * what `git log` shows; taking the newest pending commit each step
           * is. `seen` is what keeps a commit reachable twice from being
           * reported twice.
           */
          return Stream.suspend(() => {
            const cache = new Map<Oid, Commit>();
            const loadCommit = (oid: Oid) =>
              Effect.gen(function* () {
                const cached = cache.get(oid);
                if (cached !== undefined) return cached;
                const commit = yield* readHistoryCommit(oid);
                const full: Commit = { ...commit, oid };
                cache.set(oid, full);
                return full;
              });
            const when = (commit: { readonly committer: Signature }): number => {
              const at = commit.committer.at.getTime();
              return Number.isNaN(at) ? 0 : at;
            };

            return Stream.paginate(
              { frontier: new Set<Oid>([start]), seen: new Set<Oid>() },
              (state) =>
                Effect.gen(function* () {
                  if (state.frontier.size === 0) {
                    return [[], Option.none<typeof state>()] as const;
                  }

                  const commits: Commit[] = [];
                  for (const oid of state.frontier) {
                    if (state.seen.has(oid)) continue;
                    commits.push(yield* loadCommit(oid));
                  }
                  if (commits.length === 0) {
                    return [[], Option.none<typeof state>()] as const;
                  }

                  let latest = Number.NEGATIVE_INFINITY;
                  for (const commit of commits) latest = Math.max(latest, when(commit));
                  const tied = commits.filter((commit) => when(commit) === latest);

                  let eligible: Commit[];
                  if (tied.length <= 1) {
                    eligible = tied;
                  } else {
                    const shadowed = new Set<Oid>();
                    const pending: Oid[] = [];
                    for (const commit of tied) {
                      for (const parent of commit.parents) {
                        if (!state.seen.has(parent) && !shadowed.has(parent)) {
                          shadowed.add(parent);
                          pending.push(parent);
                        }
                      }
                    }
                    let tieBudget = 10_000;
                    while (pending.length > 0 && tieBudget-- > 0) {
                      const oid = pending.pop()!;
                      const commit = yield* loadCommit(oid);
                      if (when(commit) !== latest) continue;
                      for (const parent of commit.parents) {
                        if (!state.seen.has(parent) && !shadowed.has(parent)) {
                          shadowed.add(parent);
                          pending.push(parent);
                        }
                      }
                    }
                    eligible = tied.filter((commit) => !shadowed.has(commit.oid));
                  }

                  const newest = (eligible.length > 0 ? eligible : tied).reduce((best, candidate) =>
                    candidate.oid > best.oid ? candidate : best,
                  );

                  state.seen.add(newest.oid);
                  state.frontier.delete(newest.oid);
                  for (const parent of newest.parents) {
                    if (!state.seen.has(parent)) state.frontier.add(parent);
                  }

                  return [[newest], Option.some(state)] as const;
                }),
            );
          }).pipe(options?.limit === undefined ? (self) => self : Stream.take(options.limit));
        }),

      branch: Effect.fn("Repository.branch")(function* ({ base, name }) {
        // A commit is as good a base as a ref name, and every other verb here
        // takes both. Without it `checkout -b` could not work at all: it
        // resolves the tip it is branching from and hands the oid over, so
        // the ref store looked for a ref literally named `<40 hex>`, found
        // none, and every `checkout -b` failed — after rewriting the work
        // tree, which is the half that made it look like something else.
        const resolved = isOid(base) ? base : yield* refs.resolve(base);
        if (resolved === null) {
          return yield* new Invalid({ field: "base", reason: `unknown ref '${base}'` });
        }
        const from = yield* commitAt(revisionReader, resolved).pipe(
          Effect.catchTag("ObjectNotFound", () =>
            Effect.fail(
              new Invalid({
                field: "base",
                reason: `'${base}' does not name a commit`,
              }),
            ),
          ),
        );

        const ref = `refs/heads/${name}`;
        const [result] = yield* refs
          .apply([{ name: ref, value: from, expected: null, reason: `branch: from ${base}` }])
          .pipe(Effect.catchTag("Invalid", (error) => Effect.fail(error)));

        if (result === undefined || !result.applied) {
          return yield* new RefConflict({
            ref,
            expected: null,
            actual: result?.current ?? null,
          });
        }

        return from;
      }),

      receive: Effect.fn("Repository.receive")(function* (updates, options) {
        yield* hooks.preReceive(updates);
        // Per-ref checks are independent, so they run together; one rejection
        // interrupts the rest.
        yield* Effect.forEach(updates, hooks.update, { concurrency: "unbounded" });

        const applied = yield* refs.apply(updates, options);
        const results = applied.map((result, index): ReceiveResult => {
          const from = updates[index]?.expected ?? null;
          return result.applied
            ? { ref: result.name, from, to: result.current, ok: true }
            : {
                ref: result.name,
                from,
                to: result.current,
                ok: false,
                // The store's own reason when it has one — a ref it could not
                // write is not a ref somebody else moved, and a client that is
                // told the latter retries a push that cannot succeed.
                reason: result.reason ?? "ref moved",
              };
        });

        yield* hooks.postReceive(results);
        return results;
      }),

      contains: objects.has,
      canServe,

      // Traced: ingesting a pack is the expensive half of a push, and the
      // span is where its cost shows up. `ingest` rather than `unpack`: a
      // push worth keeping as a pack is kept as one — two store writes
      // however many objects it carries — and everything else (tiny,
      // oversized, or a backend without packs) explodes loose exactly as
      // before. See `Pack.ingest`.
      unpack: Effect.fn("Repository.unpack")(function* (pack) {
        return yield* Pack.ingest(pack).pipe(
          Effect.provideService(ObjectStore, objects),
          Effect.provideService(PackStore, packs),
        );
      }),

      packOf: (wants, haves) =>
        Stream.unwrap(
          // The walk is the expensive half of a fetch; the deflate that
          // follows is per-object and streams.
          Effect.withSpan("Repository.packOf")(closure(wants, haves)).pipe(
            Effect.map((oids) => Pack.pack(oids).pipe(Stream.provideService(ObjectStore, objects))),
          ),
        ),

      fetch: fetchPlan,
      packOids: (oids) => Pack.pack(oids).pipe(Stream.provideService(ObjectStore, objects)),

      readTag: (oid) => readTyped(oid, "tag", parseTag),

      tag: Effect.fn("Repository.tag")(function* ({ force, message, name, tagger, target }) {
        if (name === "" || name.includes(" ") || name.startsWith("refs/")) {
          return yield* new Invalid({ field: "name", reason: `bad tag name '${name}'` });
        }

        const resolved = isOid(target) ? target : yield* refs.resolve(target);
        if (resolved === null) {
          return yield* new Invalid({ field: "target", reason: `unknown ref '${target}'` });
        }
        const object = yield* objects.read(resolved);

        // An annotated tag is an object of its own; a lightweight one is the
        // ref alone, pointing straight at the target.
        let oid = resolved;
        if (message !== undefined) {
          const info: TagInfo =
            tagger === undefined
              ? { object: resolved, type: object.type, tag: name, message }
              : { object: resolved, type: object.type, tag: name, tagger, message };
          oid = yield* objects.write({ type: "tag", data: encodeTag(info) });
        }

        const ref = `refs/tags/${name}`;
        const update: RefUpdateDraft = { name: ref, value: oid, reason: `tag: ${name}` };
        // A tag is meant to be stable, so replacing one is opt-in.
        if (force !== true) update.expected = null;
        const [result] = yield* refs.apply([update]);

        if (result === undefined || !result.applied) {
          return yield* new RefConflict({
            ref,
            expected: null,
            actual: result?.current ?? null,
          });
        }

        return { ref, oid, target: resolved };
      }),

      deleteTag: (name) =>
        refs
          .apply([{ name: `refs/tags/${name}`, value: null, reason: "tag: delete" }])
          .pipe(Effect.map(([result]) => result?.applied === true)),

      deleteRef: Effect.fn("Repository.deleteRef")((name: string, expected?: Oid | null) => {
        const update: RefUpdateDraft = { name, value: null, reason: "delete" };
        if (expected !== undefined) update.expected = expected;
        return refs.apply([update]).pipe(Effect.map(([result]) => result?.applied === true));
      }),

      setRef: Effect.fn("Repository.setRef")(function* ({ expected, name, to }) {
        const target = isOid(to) ? to : yield* refs.resolve(to);
        if (target === null) {
          return yield* new Invalid({ field: "to", reason: `unknown ref '${to}'` });
        }
        // Refuse to point a ref at something that is not there: a dangling
        // ref is a repository nobody can clone.
        if (!(yield* objects.has(target))) return yield* new ObjectNotFound({ oid: target });

        const previous = yield* refs.read(name);
        const update: RefUpdateDraft = { name, value: target, reason: `set: ${to}` };
        if (expected !== undefined) update.expected = expected;
        const [result] = yield* refs.apply([update]);

        if (result === undefined || !result.applied) {
          return yield* new RefConflict({
            ref: name,
            expected: expected ?? null,
            actual: result?.current ?? null,
          });
        }

        return { ref: name, oid: target, previous };
      }),

      fsck: Maintenance.fsck({ objects, refs }),

      listFiles: listFilesOf,

      search: Effect.fn("Repository.search")(function* (input: {
        readonly ref?: string | undefined;
        readonly pattern: string;
        readonly path?: string | undefined;
        readonly fixed?: boolean | undefined;
        readonly ignoreCase?: boolean | undefined;
        readonly maxMatches?: number | undefined;
        readonly signal?: AbortSignal | undefined;
      }) {
        const revision = input.ref ?? "HEAD";
        const oid = isOid(revision) ? revision : yield* refs.resolve(revision);
        if (oid === null) {
          return yield* new Invalid({ field: "ref", reason: `unknown ref '${revision}'` });
        }
        const tree = yield* searchTree(oid);
        const test = yield* Effect.fromResult(
          Search.compileMatcher({
            pattern: input.pattern,
            fixed: input.fixed,
            ignoreCase: input.ignoreCase,
          }),
        );
        const limit = Math.max(1, Math.min(input.maxMatches ?? 200, Search.MAX_MATCHES));
        // Every literal search, not only the case-insensitive one. The
        // postings are case-folded, which makes them a sound over-
        // approximation for a case-sensitive needle too — a line containing it
        // exactly contains its folded bigrams — and the verifier below still
        // decides. Restricted to `ignoreCase`, a plain `grep -F` built the
        // index on every query and then read every blob in the tree anyway.
        const candidates = searchIndex.candidates(input.pattern, input.fixed === true);
        const matches: Search.SearchMatch[] = [];
        const skipped: string[] = [];
        const verified = new Map<Oid, ReadonlyArray<Search.LineMatch>>();
        const MAX_SEARCH_RESPONSE_BYTES = 1024 * 1024;
        let responseBytes = 0;
        let truncated = false;

        for (const file of yield* listFilesOf(tree)) {
          // A browser's superseded query stops between tree/blob reads. Server
          // request interruption reaches this Effect through its own scope.
          yield* Effect.suspend(() =>
            input.signal?.aborted === true ? Effect.interrupt : Effect.void,
          );
          if (isGitlink(file.mode) || isSymlink(file.mode)) continue;
          if (!Search.underPath(file.path, input.path)) continue;

          let blob = searchIndex.get(file.oid);
          let data: Uint8Array | undefined;
          if (blob === undefined) {
            data = yield* readBlobAt(file.oid);
            blob = searchIndex.observe(file.oid, data);
          }
          if (blob.state === "too-large") {
            skipped.push(file.path);
            continue;
          }
          if (blob.state === "binary") continue;
          // A miss was read above and must be verified: `candidates` was taken
          // before this walk, so an ordinal minted during it cannot appear in
          // it, and rejecting on that absence made every first search of an
          // index return nothing. Unicode blobs remain verifier-only because
          // JavaScript case folding is wider than ASCII; only an ASCII-indexed
          // blob already in that snapshot may be rejected by the prefilter.
          if (
            blob.state === "searchable" &&
            data === undefined &&
            candidates !== null &&
            !candidates.has(blob.ordinal)
          ) {
            continue;
          }

          let lines = verified.get(file.oid);
          if (lines === undefined) {
            lines = Search.verify(data ?? (yield* readBlobAt(file.oid)), test, limit);
            verified.set(file.oid, lines);
          }
          for (const line of lines) {
            const text = line.text.length > 512 ? line.text.slice(0, 512) : line.text;
            responseBytes += text.length + file.path.length;
            if (responseBytes > MAX_SEARCH_RESPONSE_BYTES) {
              truncated = true;
              break;
            }
            matches.push({ path: file.path, line: line.line, text });
            if (matches.length >= limit) {
              truncated = true;
              break;
            }
          }
          if (truncated) break;
        }
        return { matches, truncated, skipped };
      }),

      findPath: Effect.fn("Repository.findPath")(function* (tree, path) {
        const segments = path.split("/").filter((segment) => segment !== "");
        let current = tree;

        for (let index = 0; index < segments.length; index++) {
          const entries = yield* readTreeEntries(current);
          const entry = entries.find((candidate) => candidate.name === segments[index]);
          if (entry === undefined) return null;
          if (index === segments.length - 1) return entry;
          if (!isTree(entry.mode)) return null;
          current = entry.oid;
        }

        return null;
      }),

      reflog: refs.reflog,

      commitTree: ({ author, committer, message, parents, raw, tree }) =>
        objects.write({
          type: "commit",
          data: encodeCommit(
            raw === undefined
              ? { tree, parents, author, committer: committer ?? author, message }
              : { tree, parents, author, committer: committer ?? author, message, raw },
          ),
        }),

      merge: Effect.fn("Repository.merge")(function* (input) {
        // Capture the destination before resolving or reading either history.
        // Reading it at settlement would accept a push that arrived mid-merge
        // as the expected value, then overwrite it with a result built without it.
        const expected =
          input.expected !== undefined
            ? input.expected
            : input.into === undefined || isOid(input.into)
              ? undefined
              : yield* refs.read(input.into);
        const resolveCommit = (name: string) =>
          Effect.gen(function* () {
            const oid = isOid(name) ? name : yield* refs.resolve(name);
            if (oid === null) {
              return yield* new Invalid({ field: "ref", reason: `unknown ref '${name}'` });
            }
            return yield* commitAt(revisionReader, oid);
          });

        const ours = yield* resolveCommit(input.ours);
        const theirs = yield* resolveCommit(input.theirs);
        const strategy = input.strategy ?? "recursive";

        const settled = (kind: MergeOutcome["kind"], commit: Oid, tree: Oid, base: Oid | null) =>
          Effect.gen(function* () {
            if (input.into !== undefined && kind !== "up-to-date") {
              const update: RefUpdateDraft = {
                name: input.into,
                value: commit,
                reason: `merge: ${input.theirs}`,
              };
              if (expected !== undefined) update.expected = expected;
              const [result] = yield* refs.apply([update]);
              if (result === undefined || !result.applied) {
                return yield* new RefConflict({
                  ref: input.into,
                  expected: expected ?? null,
                  actual: result?.current ?? null,
                });
              }
            }
            return { kind, commit, tree, base, conflicts: [] } satisfies MergeOutcome;
          });

        // The decision itself, shared with the boundary that re-derives one to
        // check it; `merge` is that plus a commit and a ref move.
        const { base, tree, conflicts } = yield* mergeTree({ ours, theirs, strategy });

        // Already contained: there is nothing of theirs we do not have. The
        // tree is ours, which is what `mergeTree` named.
        if (base === theirs) {
          return { kind: "up-to-date", commit: ours, tree, base, conflicts: [] };
        }

        // Ours is an ancestor of theirs, so the merge is a ref move — unless
        // the caller wants the merge commit recorded anyway. Either way the
        // tree is theirs, which is again what `mergeTree` named.
        if (base === ours && input.noFastForward !== true) {
          return yield* settled("fast-forward", theirs, tree, base);
        }

        if (conflicts.length > 0)
          return { kind: "conflicted", commit: null, tree, base, conflicts };

        const message = input.message ?? `Merge ${input.theirs} into ${input.into ?? input.ours}\n`;
        const commit = yield* objects.write({
          type: "commit",
          data: encodeCommit({
            tree,
            parents: [ours, theirs],
            author: input.author,
            committer: input.author,
            message,
          }),
        });

        return yield* settled("merged", commit, tree, base);
      }),

      mergeBase,
      mergeTree,
      hasAlternates:
        objects.shared === undefined
          ? Effect.succeed(false)
          : objects.shared.pipe(Effect.map((info) => info.alternates.length > 0)),

      isReachable: Effect.fn("Repository.isReachable")(function* (target) {
        const listed = yield* refs.list();
        const roots: Oid[] = listed.map(([, oid]) => oid);
        const headOid = yield* refs.resolve("HEAD");
        if (headOid !== null) roots.push(headOid);
        const result = yield* reachable(objects, roots, { ignoreMissing: true }).pipe(
          Effect.catchTags({
            RequestLimitExceeded: () => Effect.succeed({ seen: new Set<Oid>(), order: [] }),
            ObjectNotFound: () => Effect.succeed({ seen: new Set<Oid>(), order: [] }),
          }),
        );
        return result.seen.has(target);
      }),

      isAncestor: Effect.fn("Repository.isAncestor")(
        function* (ancestor, descendant) {
          if (ancestor === descendant) return true;
          const from = yield* commitAt(revisionReader, ancestor);
          const to = yield* commitAt(revisionReader, descendant);
          if (from === to) return true;
          const seen = new Set<Oid>();
          const stack: Oid[] = [to];
          let steps = 0;
          const MAX_ANCESTOR_STEPS = 200_000;
          while (stack.length > 0 && steps++ < MAX_ANCESTOR_STEPS) {
            const oid = stack.pop()!;
            if (oid === from) return true;
            if (seen.has(oid)) continue;
            seen.add(oid);
            const commit = yield* readHistoryCommit(oid).pipe(
              Effect.map((value): CommitInfo | null => value),
              Effect.catchTag("ObjectNotFound", () => Effect.succeed(null)),
            );
            if (commit !== null) {
              for (const parent of commit.parents) {
                if (parent === from) return true;
                if (!seen.has(parent)) stack.push(parent);
              }
            }
          }
          return false;
        },
        Effect.catchTag("ObjectNotFound", () => Effect.succeed(false)),
      ),

      ancestry,

      gc: (options) => Maintenance.gc({ objects, packs, refs }, options),
    });
  }),
).pipe(Layer.provide(Search.memory));
