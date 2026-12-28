/**
 * JSON API.
 *
 * One `HttpApi` definition: the server handlers decode payloads through the
 * same schemas a derived client would use, and the errors on the wire are the
 * tagged classes from `git/Error.ts` — a `RefConflict` arrives as
 * `{ _tag: "RefConflict", ref, expected, actual }` with its status read from
 * the class's own `httpApiStatus` annotation, not from a mapping table.
 *
 * `layer` is host-neutral: it needs `Repository` and a router, nothing else.
 * The Durable Object turns it into a fetch handler with
 * `HttpRouter.toWebHandler`; any other host would do the same.
 *
 * The file is long because the declaration is one value on purpose: the
 * derived client and the OpenAPI surface both hang off `api`, and splitting
 * the groups across modules would trade a scrollbar for a cycle between the
 * declaration and its handlers. Everything that is not declaration or a thin
 * handler lives elsewhere — the server-as-client machinery in `Sync.ts`, the
 * algorithms in `git/`.
 */
import { Effect, FileSystem, Layer, Option, Path, Schema, Stream } from "effect";
import { Etag, HttpPlatform, HttpServerResponse } from "effect/http";
import {
  HttpApi,
  HttpApiBuilder,
  HttpApiEndpoint,
  HttpApiGroup,
  HttpApiSchema,
} from "effect/http-api";

import { push as pushToRemote, type PushRef } from "../client/Push.ts";
import { isBinary, unified } from "../git/Diff.ts";
import {
  AnchorResolutionFailure,
  RequestLimitExceeded,
  Invalid,
  ObjectNotFound,
  PackCorrupt,
  RefConflict,
} from "../git/Error.ts";
import {
  EMPTY_TREE_OID,
  hashObject,
  isGitlink,
  isTree,
  type CommitInfo,
  type Signature,
  type TreeEntry,
} from "../git/Format.ts";
import { next as bisectNext } from "../git/Bisect.ts";
import { forPath as pathHistory } from "../git/History.ts";
import { type Strategy as MergeStrategy } from "../git/Merge.ts";
import { cherryPick, rebase } from "../git/Rebase.ts";
import * as Redaction from "../hub/Redaction.ts";
import * as HubEvent from "../hub/Event.ts";
import {
  approvals as pullApprovals,
  project as projectPull,
  type PullRequest as ProjectedPull,
} from "../hub/Projection.ts";
import * as HubTask from "../hub/Task.ts";
import { hierarchy } from "../hub/TaskHierarchy.ts";
import * as HubSession from "../hub/Session.ts";
import * as Trace from "../hub/Trace.ts";
import * as Exposure from "../context/Exposure.ts";
import * as Pack from "../context/Pack.ts";
import * as Render from "../context/Render.ts";
import * as Records from "../telemetry/Records.ts";
import * as HubNote from "../hub/Note.ts";
import * as HubNotes from "../hub/NoteProjection.ts";
import * as NoteAudit from "../hub/NoteAudit.ts";
import * as NoteIndex from "../hub/NoteIndex.ts";
import * as HubMemory from "../hub/Memory.ts";
import { AnchorResolver } from "../hub/Anchor.ts";
import { archive as archiveTree, type Format as ArchiveFormat } from "./Archive.ts";
import {
  project as projectTrust,
  type Projection as TrustProjection,
} from "../trust/Projection.ts";
import {
  type Fingerprint,
  fingerprint as fingerprintOf,
  NAMESPACE as SIGNING_NAMESPACE,
  verify as verifySignature,
} from "../crypto/SshSignature.ts";
import { authorizeKey } from "../trust/Verify.ts";
import { write as writeRecord } from "../trust/Record.ts";
import { type FileChange, Repository, treeAt } from "../git/Repository.ts";
import * as Policy from "./Policy.ts";
import * as Auth from "./Auth.ts";
import * as Whoami from "./Whoami.ts";
import { permits } from "../trust/Certificate.ts";
import { readGenesis } from "../trust/Genesis.ts";
import { isOid, type Oid, type RefUpdate } from "../git/Store.ts";
import { NewRemoteWire, redact as redactRemote, Remotes } from "./Remotes.ts";
import {
  BranchCreateRequest,
  Commit as CommitResponse,
  CommitCreated,
  CommitPage,
  Deleted,
  DiffRequest,
  DiffResponse,
  Encoding,
  FetchResult,
  FileContent,
  FilesResponse,
  FileWrite,
  FsckReport,
  GcReport,
  GcRequest as GcRequestWire,
  GrepRequest,
  GrepResponse,
  BisectAnswer,
  HistoryPage,
  HubEventAppended,
  type HubEventAttachment,
  HubEventRequest,
  type HubMergeable,
  HubMerged,
  HubMergeRequest,
  HubMembersResponse,
  HubPullDetail,
  HubPullPage,
  HubPullSummary,
  HubNoteCheck,
  HubNoteDetail,
  HubNotePage,
  HubWhy,
  HubSessionDetail,
  HubSessionPage,
  HubSessionSummary,
  HubTaskPage,
  LogResponse,
  PolicyAnswer,
  PolicyRulesWrite,
  PolicyWritten,
  ReplayResult,
  MergeResult,
  OidString,
  Page,
  PullResult,
  PushResult,
  RawObject as RawObjectResponse,
  Ref,
  ReflogResponse,
  RefsResponse,
  RemoteList,
  RemoteWire,
  ResetRequest,
  ResetResult,
  TagCreated,
  TagRead,
  WebhookList,
  WebhookWire,
} from "./ApiContract.ts";

/** `NewRemote` under construction: built field by field, handed over as one. */
interface RemoteRequest {
  name: string;
  url: string;
  credential?: string;
  key?: string;
  sync?: { mode: "manual" | "fetch" | "push" | "mirror"; refs: ReadonlyArray<string> };
}
import { NewSubscriberWire, redact, Subscribers } from "./Subscribers.ts";
import { fetchFrom, pull, remoteFor } from "./Sync.ts";

/** JSON has no `Date`: `at` crosses as an ISO string, `offset` in minutes. */
const SignatureWire = Schema.Struct({
  name: Schema.optional(Schema.String),
  email: Schema.optional(Schema.String),
  at: Schema.optional(Schema.String),
  offset: Schema.optional(Schema.Finite),
});
type SignatureWire = (typeof SignatureWire)["Type"];

const signatureFrom = (author: SignatureWire | undefined): Signature => ({
  name: author?.name ?? "Anonymous",
  email: author?.email ?? "anonymous@example.com",
  at: author?.at === undefined ? new Date() : new Date(author.at),
  offset: author?.offset ?? 0,
});

const RepoParam = { repo: Schema.String };

/** The replay wire, shared with the browser; see `ApiContract.ReplayResult`. */
const ReplayOutcomeWire = ReplayResult;

const Cursor = {
  cursor: Schema.optional(Schema.String),
  limit: Schema.optional(Schema.String),
};

/**
 * Blob content crosses as text by default and base64 when asked, because a
 * JSON API that demands base64 for a README is unusable and one that cannot
 * carry a PNG is incomplete. Reads always answer base64: the server cannot
 * know a blob is text, and guessing would corrupt the bytes that are not.
 */
const encoder = new TextEncoder();
const decoder = new TextDecoder();

const decodeContent = (content: string, encoding: "utf8" | "base64" | undefined): Uint8Array => {
  if (encoding !== "base64") return encoder.encode(content);
  const binary = atob(content);
  const bytes = new Uint8Array(binary.length);
  for (let index = 0; index < binary.length; index++) bytes[index] = binary.charCodeAt(index);
  return bytes;
};

const toBase64 = (bytes: Uint8Array): string => {
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary);
};

const TreeEntryWire = Schema.Struct({
  mode: Schema.String,
  name: Schema.String,
  oid: OidString,
});

/**
 * A branch name as a ref, for the payloads that accept either spelling.
 *
 * `HEAD` is left alone: it is already a full ref name, and qualifying it
 * produced a literal branch called `refs/heads/HEAD` — so a merge `into:
 * "HEAD"` reported success while the checked-out branch never moved. Left as
 * it is, it reaches the ref-name check that refuses it, which is the clean
 * failure it had before.
 */
const refNameOf = (value: string): string =>
  value === "HEAD" || value.startsWith("refs/") ? value : `refs/heads/${value}`;

/**
 * The same, for a destination a caller may only name as a branch.
 *
 * An object id is not a destination: nothing moves it, and qualifying one made
 * `into: "<40 hex>"` create a branch *named after the object id* — silently,
 * and reported as success. Refused instead, which is the answer the caller can
 * act on. `Repository.merge` still resolves an oid `into` for its own callers;
 * what is closed here is the door that let a request spell one.
 */
const branchRefOf = Effect.fn("Api.branchRefOf")(function* (value: string) {
  if (isOid(value)) {
    return yield* new Invalid({
      field: "into",
      reason: "a destination is a branch, not an object id",
    });
  }
  return refNameOf(value);
});

/**
 * A revision as the API takes one, anywhere: an oid, `HEAD`, a full
 * `refs/…` name, or a bare branch. One normalizer so every endpoint answers
 * the same spellings — `main`, `refs/heads/main`, `HEAD`, or the oid
 * itself — instead of each client qualifying at its own boundary. Bare
 * names mean branches; anything else is named in full.
 *
 * The empty string means `HEAD`, as `treeOfRef` has always read it: a client
 * that sends `ref: ""` for "wherever the repository is" got `refs/heads/`
 * here and a 400 for a request that used to answer, because this normalizer
 * replaced that reading on the endpoints it was applied to.
 */
const revisionOf = (value: string): string =>
  value === "" ? "HEAD" : isOid(value) ? value : refNameOf(value);

const gateWrite = Effect.fn("Api.gateWrite")(function* (ref: string, rewrites = false) {
  // Fail closed: a policy that cannot be evaluated refuses the write rather
  // than allowing it. The alternative is a repository whose protection turns
  // itself off the moment its own trust state cannot be read.
  const refusal = yield* Policy.gateWrite(ref, rewrites).pipe(
    Effect.orElseSucceed(() => "the repository's policy could not be evaluated"),
  );
  if (refusal !== null) return yield* new Invalid({ field: "ref", reason: refusal });
});

/**
 * The requester may read this repository.
 *
 * Every ordinary read is charged `repo.read` by the guard before a handler
 * runs. The exceptions are the verbs whose *primary* effect is a write but
 * whose work involves sending content elsewhere, which the guard charges
 * `source.push` — a capability that does not carry `repo.read`, deliberately,
 * because a contributor who may push need not be able to read everything.
 */
const requireRead = Effect.fn("Api.requireRead")(function* () {
  // Fail closed. Reading an unreadable genesis as "not hub-enabled" would let
  // the copy through at the moment storage was least trustworthy — the exact
  // fail-open `Auth.authenticate` and `Policy.gate` each refuse.
  const stored = yield* readGenesis().pipe(
    Effect.mapError(
      () => new Invalid({ field: "repo", reason: "the repository's identity could not be read" }),
    ),
  );
  if (stored === null) return;

  // No requester at all is a host that did not provide one, not an anonymous
  // request — and `Auth.anonymous` carries the *empty* projection, which has
  // no members and so reads as a repository anonymous readers may clone. Left
  // to the fallback, a hub-enabled repository that restricts reads answered
  // `POST /push` to anybody the moment the context was missing, which is the
  // fail-open this function's own comment says it refuses.
  const requester = yield* Effect.serviceOption(Auth.Requester);
  if (Option.isNone(requester)) {
    return yield* new Invalid({
      field: "capability",
      reason: "sending this repository's objects elsewhere needs repo.read",
    });
  }
  const who = requester.value;
  if (permits(who.capabilities, "repo.read")) return;

  // A repository the world may already clone has nothing to protect here: a
  // member scoped to `source.push` could copy it out by cloning it themselves,
  // and refusing them the verb would only be theatre.
  if (Auth.anonymousReadAllowed(who.projection)) return;

  return yield* new Invalid({
    field: "capability",
    reason: "sending this repository's objects elsewhere needs repo.read",
  });
});

/**
 * The requester holds a capability, for verbs the ref gates never see.
 *
 * A webhook or a remote is a *destination* this repository will send to, and
 * `gc` is an irreversible rewrite of the object store. None of them moves a
 * ref, so `Policy.gateWrite` has nothing to judge — and the guard's charge is
 * deliberately coarse there, `source.push` *or* `source.delete`, because it
 * cannot see a push's commands. Left at that, a bot scoped to delete a branch
 * could register a webhook receiving every push, or collect the repository.
 *
 * Fails closed on a missing requester for the reason `requireRead` gives: an
 * absent context is a host that did not say who is asking.
 */
const requireCapability = Effect.fn("Api.requireCapability")(function* (capability: string) {
  // A repository with no genesis has no membership to charge anything against.
  // The guard is no help here either: it lets every *read* through on such a
  // repository, exactly as a plain git repository has always done — and these
  // verbs are not reads whatever their method says. Left at "no genesis, no
  // charge", a plain repository served read-only handed its webhook delivery
  // URLs and every remote it pushes to, to anybody who could reach it.
  //
  // So the host's own decision stands in for the membership there is none of:
  // a repository opened to anonymous writes is one whose operator has said
  // anybody may administer it, and one that was not is closed. That keeps
  // `serve --open` working and stops a repository nobody opened from being
  // administered — or read — by strangers.
  const stored = yield* readGenesis().pipe(
    Effect.mapError(
      () => new Invalid({ field: "repo", reason: "the repository's identity could not be read" }),
    ),
  );
  if (stored === null) {
    const open = yield* Effect.serviceOption(Auth.AnonymousWrites);
    if (Option.getOrElse(open, () => false)) return;
    return yield* new Invalid({
      field: "capability",
      reason: `this repository has no membership to authorize ${capability}; run \`hub init\``,
    });
  }

  if (
    yield* Policy.permitsRequester(capability).pipe(
      Effect.mapError(
        () =>
          new Invalid({ field: "capability", reason: "current membership could not be verified" }),
      ),
    )
  )
    return;
  return yield* new Invalid({ field: "capability", reason: `this needs ${capability}` });
});

/**
 * Whether landing on `into` would drop commits it already holds.
 *
 * Asked before the work, which is why it asks about the *bases* rather than
 * about the result: a replay lands on top of `onto`, and a merge commit holds
 * both of its sides, so a destination either side already reaches is one the
 * write contains. Charged on whether `into` merely exists instead, an ordinary
 * fast-forward — `{onto: "main", into: "main"}` — was refused to a member
 * holding `source.push`, and comparing tips by oid missed the case where a
 * side reaches the destination without being it.
 */
export const discards = Effect.fn("Api.discards")(function* (
  into: string,
  bases: ReadonlyArray<string>,
) {
  const repository = yield* Repository;
  // Resolved exactly as `Repository.merge` resolves them: an oid as itself,
  // anything else through the ref store, which follows symrefs. Qualifying
  // first answered `null` for `HEAD`, and a `null` side is a side nothing
  // matches — so the write was charged a rewrite for the one spelling git
  // itself uses most.
  const at = (revision: string) =>
    isOid(revision)
      ? Effect.succeed(revision)
      : repository.resolve(revision).pipe(Effect.catchTag("StorageFailure", Effect.die));

  // Reported as well as judged. The verdict is about the value `into` held at
  // this instant, and the write happens after a merge or a replay that can
  // take as long as the history is deep — so the write has to swap against
  // *this* value, or a push landing in the window turns a write judged a
  // fast-forward into one that drops commits, which is `source.force-push`'s
  // to allow and not this caller's.
  //
  // Two readings of "what `into` is now", and they differ for a symbolic ref.
  // Reachability wants the commit it resolves to; the compare-and-swap wants
  // exactly what the store will compare against, which is the ref's own value
  // — `null` for a symref, and nothing at all when the destination was spelled
  // as an oid. Handing the resolved oid over as the swap names a value nobody
  // wrote, so every write to a symbolic destination failed as a conflict for
  // good. `Policy.evaluate` splits the same two readings for the same reason.
  const swap = isOid(into)
    ? undefined
    : yield* repository.readRef(into).pipe(Effect.catchTag("StorageFailure", Effect.die));
  const tip = yield* at(into);
  // A destination that does not exist yet holds nothing a write could discard.
  if (tip === null) return { rewrites: false, swap } as const;
  for (const base of bases) {
    const oid = yield* at(base);
    // A base this repository cannot resolve is not evidence of a rewrite. The
    // verb is about to fail on that revision anyway, and claiming a rewrite
    // here turns "unknown revision" into a `source.force-push` refusal — an
    // answer that is both wrong and only given to callers who lack that
    // capability, so the same request reports two different problems depending
    // on who asks it.
    if (oid === null) return { rewrites: false, swap } as const;
    if (oid === tip) return { rewrites: false, swap } as const;
    const reaches = yield* repository.isAncestor(tip, oid).pipe(
      Effect.catchTags({
        ObjectNotFound: () => Effect.succeed(false),
        StorageFailure: Effect.die,
      }),
    );
    if (reaches) return { rewrites: false, swap } as const;
  }
  return { rewrites: true, swap } as const;
});

const gateOne = Effect.fn("Api.gateOne")(function* (update: RefUpdate) {
  // Fail closed, for the reason `gateWrite` gives.
  const judged = yield* Policy.gate([update], true, false).pipe(Effect.orElseSucceed(() => null));
  if (judged === null) {
    return yield* new Invalid({
      field: "ref",
      reason: "the repository's policy could not be evaluated",
    });
  }

  const refusal = judged.refused.at(0);
  if (refusal !== undefined) {
    return yield* new Invalid({ field: "ref", reason: refusal.reason });
  }
  return judged.updates.at(0) ?? update;
});

const changesOf = (files: ReadonlyArray<FileWrite>): ReadonlyArray<FileChange> =>
  files.map((file) => {
    const content = file.content === null ? null : decodeContent(file.content, file.encoding);
    return file.mode === undefined
      ? { path: file.path, content }
      : { path: file.path, content, mode: file.mode };
  });

/** `writeFiles`, with `base` threaded through only when the caller has one. */
const writeFilesOf = (
  repository: Repository["Service"],
  base: Oid | undefined,
  files: ReadonlyArray<FileWrite>,
) => {
  const changes = changesOf(files);
  return base === undefined
    ? repository.writeFiles({ changes })
    : repository.writeFiles({ base, changes });
};

/**
 * A page's bounds, from query strings that are whatever a client sent.
 *
 * `Number.parseInt` alone answers `NaN` for `?limit=abc`, and `slice(0, NaN)`
 * is empty — so a repository with a hundred branches reports none, with
 * `has_more: false`, instead of an error. The cap is the other half: without
 * one, `?limit=1e9` asks a history walk to run to the end of the graph.
 */
const PAGE_MAX = 100;

/**
 * Whether a path is under a caller's prefix, on path boundaries.
 *
 * A bare `startsWith` makes `?path=src` match `src-generated/tmp.ts`, so a
 * scoped diff or grep silently reports files from a directory the caller
 * never named — and `?path=s` matches most of the repository.
 */
const under = (path: string, prefix: string | undefined): boolean => {
  if (prefix === undefined || prefix === "") return true;
  const trimmed = prefix.endsWith("/") ? prefix.slice(0, -1) : prefix;
  return path === trimmed || path.startsWith(`${trimmed}/`);
};
const CURSOR_MAX = 10_000;

const bounds = (query: { cursor?: string | undefined; limit?: string | undefined }) => {
  const whole = (value: string | undefined, fallback: number) => {
    if (value === undefined) return fallback;
    const parsed = Number.parseInt(value, 10);
    return Number.isInteger(parsed) && parsed >= 0 ? parsed : null;
  };

  const start = whole(query.cursor, 0);
  const size = whole(query.limit, 50);
  // The cursor is added to the walk limit, so capping only the page size
  // leaves `?cursor=999999999` asking for exactly the unbounded history walk
  // the cap exists to prevent. Paging deeper than this is a different query.
  if (start === null || size === null) return null;
  // Past the bound is the end of what this endpoint will page through: an
  // empty last page. Clamping the offset instead would hand the client the
  // same page again with `has_more`, which is a loop.
  //
  // The floor is the same argument from the other end: `?limit=0` advances the
  // cursor by nothing, so an empty page comes back with `has_more` and the
  // cursor the client just sent, and following it never terminates. One is the
  // smallest page that makes progress.
  return { size: Math.min(Math.max(size, 1), PAGE_MAX), start, beyond: start > CURSOR_MAX };
};

/** Cursors are opaque to clients; here they are simply an offset. */
const page = <A>(
  items: ReadonlyArray<A>,
  query: { cursor?: string | undefined; limit?: string | undefined },
) => {
  const limits = bounds(query);
  // A cursor that is not a number, or is past the bound, addresses nothing:
  // an empty last page says so, where restarting at zero — or clamping —
  // would loop a client through the list again.
  if (limits === null || limits.beyond) return { items: [], next_cursor: null, has_more: false };
  const { size, start } = limits;
  const slice = items.slice(start, start + size);
  const more = start + size < items.length;
  return { items: slice, next_cursor: more ? String(start + size) : null, has_more: more };
};

/**
 * One commit on the wire — the same shape from `log`, `commits` and `read`,
 * so no client re-parses a raw object for an author line.
 */
const safeIso = (date: Date): string =>
  Number.isNaN(date.getTime()) ? new Date(0).toISOString() : date.toISOString();

const commitView = (oid: Oid, commit: CommitInfo) => ({
  oid,
  message: commit.message,
  subject: (commit.message.split("\n", 1)[0] ?? "").trim(),
  author: { name: commit.author.name, email: commit.author.email },
  at: safeIso(commit.author.at),
  parents: [...commit.parents],
  tree: commit.tree,
});

/** The listing form of the shared view: no `tree`, spelled out rather than
 * left to the schema's excess-key stripping. */
const commitListItem = (oid: Oid, commit: CommitInfo) => {
  const view = commitView(oid, commit);
  return {
    oid: view.oid,
    message: view.message,
    subject: view.subject,
    author: view.author,
    at: view.at,
    parents: view.parents,
  };
};

/**
 * What a commit's tree should be: stated outright, built from paths on top of
 * whatever the branch already holds, or empty. The middle case is the one that
 * makes the JSON API able to create content at all — it reads the branch tip
 * so a commit adds to the tree instead of replacing it.
 */
const treeFor = (
  repository: Repository["Service"],
  branch: string,
  payload: {
    readonly tree?: Oid | undefined;
    readonly files?: ReadonlyArray<FileWrite> | undefined;
    readonly expected?: Oid | null | undefined;
  },
) =>
  Effect.gen(function* () {
    if (payload.tree !== undefined) return { tree: payload.tree, from: undefined };
    if (payload.files === undefined) return { tree: EMPTY_TREE_OID, from: undefined };

    const ref = branch.startsWith("refs/") ? branch : `refs/heads/${branch}`;
    const tip = yield* repository.resolve(ref);
    if (payload.expected !== undefined && payload.expected !== tip) {
      return yield* new RefConflict({ ref, expected: payload.expected, actual: tip });
    }
    const base = tip === null ? undefined : (yield* repository.readCommit(tip)).tree;

    const tree = yield* writeFilesOf(repository, base, payload.files);

    // The tip this tree was layered onto. `commit` re-reads the ref for its
    // parent, and the object writes above take long enough for another commit
    // to land in between — which would then be parented over and its files
    // silently reverted. `CommitPack.ts` pins the same value for the same
    // reason; a caller who named their own `expected` keeps it.
    return { tree, from: tip };
  });

const ARCHIVE_TYPES = {
  tar: "application/x-tar",
  "tar.gz": "application/gzip",
  zip: "application/zip",
} as const satisfies Record<ArchiveFormat, string>;

/** The tree a ref names, defaulting to HEAD — what "at this revision" means. */
const treeOfRef = (repository: Repository["Service"], ref: string | undefined) =>
  Effect.gen(function* () {
    const name = ref === undefined || ref === "" ? "HEAD" : ref;
    const oid = isOid(name) ? name : yield* repository.resolve(refNameOf(name));
    if (oid === null) return yield* new Invalid({ field: "ref", reason: `unknown ref '${name}'` });
    return yield* treeAt(repository, oid);
  }).pipe(Effect.catchTag("StorageFailure", Effect.die));

const subtreeAt = (repository: Repository["Service"], tree: Oid, path: string) =>
  repository.findPath(tree, path).pipe(
    Effect.catchTag("StorageFailure", Effect.die),
    Effect.flatMap((entry) =>
      entry === null || !isTree(entry.mode)
        ? Effect.fail(new ObjectNotFound({ oid: path }))
        : Effect.succeed(entry.oid),
    ),
  );

/**
 * Which remote an operation acts on: a stored `name`, or a `url` outright.
 * Exactly one — a request that gives both has not said which credential it
 * expects to be used.
 */
const RemoteTarget = {
  name: Schema.optional(Schema.String),
  url: Schema.optional(Schema.String),
};

const repo = HttpApiGroup.make("repo")
  .add(
    // Answered for whoever is asking: an anonymous request is told that it may
    // do nothing rather than being refused the question, and a credential is
    // told what that credential may do rather than what its key was granted.
    //
    // Charged `repo.read` all the same, because the guard charges every GET
    // one and this is a GET. On a private repository that is a real edge: a
    // key granted `source.push` and nothing else cannot ask this over the
    // wire, and has to use the CLI form or be granted `repo.read` as well —
    // which agents.md tells operators to do anyway, since such a key cannot
    // clone either.
    HttpApiEndpoint.get("whoami", "/whoami", {
      params: RepoParam,
      success: Whoami.Answer,
      error: [RequestLimitExceeded, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.post("create", "/commit", {
      params: RepoParam,
      payload: Schema.Struct({
        author: Schema.optional(SignatureWire),
        branch: Schema.optional(Schema.String),
        message: Schema.optional(Schema.String),
        /** absent = append to the branch; `null` = branch must not exist. */
        expected: Schema.optional(Schema.NullOr(OidString)),
        /**
         * The content, three ways: an explicit `tree`, or `files` applied to
         * the branch's current tree, or neither for an empty commit.
         */
        tree: Schema.optional(OidString),
        files: Schema.optional(Schema.Array(FileWrite)),
      }),
      success: CommitCreated,
      error: [RefConflict, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.post("blob", "/blob", {
      params: RepoParam,
      payload: Schema.Struct({
        content: Schema.String,
        encoding: Schema.optional(Encoding),
      }),
      success: Schema.Struct({ oid: OidString }),
      // Writing objects is a write, and "you may not" is an answer this has
      // to be able to give.
      error: Invalid,
    }),
  )
  .add(
    HttpApiEndpoint.get("readBlob", "/blob/:oid", {
      params: { ...RepoParam, oid: OidString },
      success: Schema.Struct({
        content: Schema.String,
        encoding: Schema.Literals(["base64"]),
        size: Schema.Finite,
      }),
      error: ObjectNotFound,
    }),
  )
  .add(
    HttpApiEndpoint.post("tree", "/tree", {
      params: RepoParam,
      payload: Schema.Struct({
        /** Entries as they are, or `files` to build them from paths. */
        entries: Schema.optional(Schema.Array(TreeEntryWire)),
        files: Schema.optional(Schema.Array(FileWrite)),
        base: Schema.optional(OidString),
      }),
      success: Schema.Struct({ oid: OidString }),
      error: [ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("readTree", "/tree/:oid", {
      params: { ...RepoParam, oid: OidString },
      success: Schema.Struct({ entries: Schema.Array(TreeEntryWire) }),
      error: ObjectNotFound,
    }),
  )
  .add(
    HttpApiEndpoint.get("read", "/commit/:oid", {
      params: { ...RepoParam, oid: OidString },
      success: CommitResponse,
      error: ObjectNotFound,
    }),
  )
  .add(
    HttpApiEndpoint.get("log", "/log/:oid", {
      params: { ...RepoParam, oid: OidString },
      success: LogResponse,
      error: ObjectNotFound,
    }),
  )
  .add(
    HttpApiEndpoint.get("refs", "/refs", {
      params: RepoParam,
      success: RefsResponse,
    }),
  )
  .add(
    // The paged form. `refs` stays as it is: the smart-HTTP advertisement
    // needs every ref anyway, and breaking it would buy nothing.
    HttpApiEndpoint.get("branches", "/branches", {
      params: RepoParam,
      query: Cursor,
      success: Page(Ref),
    }),
  )
  .add(
    HttpApiEndpoint.post("branch", "/branches/create", {
      params: RepoParam,
      payload: BranchCreateRequest,
      success: Ref,
      error: [RefConflict, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.post("tagCreate", "/tags", {
      params: RepoParam,
      payload: Schema.Struct({
        name: Schema.String,
        /** A ref or an oid. */
        target: Schema.String,
        /** Present makes it annotated; absent makes it lightweight. */
        message: Schema.optional(Schema.String),
        tagger: Schema.optional(SignatureWire),
        force: Schema.optional(Schema.Boolean),
      }),
      success: TagCreated,
      error: [RefConflict, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("tags", "/tags", {
      params: RepoParam,
      query: Cursor,
      success: Page(Ref),
    }),
  )
  .add(
    HttpApiEndpoint.get("tagRead", "/tag/:oid", {
      params: { ...RepoParam, oid: OidString },
      success: TagRead,
      error: ObjectNotFound,
    }),
  )
  .add(
    HttpApiEndpoint.delete("tagRemove", "/tags/:name", {
      params: { ...RepoParam, name: Schema.String },
      success: Deleted,
      error: Invalid,
    }),
  )
  .add(
    // Integrity, which the storage contract cannot answer: it proves the
    // store returns what it was given, not that what it kept is still a git
    // object.
    HttpApiEndpoint.post("fsck", "/fsck", {
      params: RepoParam,
      success: FsckReport,
      // `Invalid` when the caller may not ask: a whole-store scan is charged
      // like the other maintenance verbs.
      error: [Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.delete("branchRemove", "/branches/:name", {
      params: { ...RepoParam, name: Schema.String },
      success: Deleted,
      error: Invalid,
    }),
  )
  .add(
    /**
     * Move a ref to a commit. This is `reset --hard` and "restore this
     * branch to that commit" both — on a bare repository they are the same
     * operation, and the only question worth asking is what the ref was
     * expected to be, so a concurrent push is not silently discarded.
     */
    HttpApiEndpoint.post("reset", "/reset", {
      params: RepoParam,
      payload: ResetRequest,
      success: ResetResult,
      error: [RefConflict, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.post("merge", "/merge", {
      params: RepoParam,
      payload: Schema.Struct({
        ours: Schema.String,
        theirs: Schema.String,
        author: Schema.optional(SignatureWire),
        message: Schema.optional(Schema.String),
        strategy: Schema.optional(Schema.Literals(["recursive", "ours", "theirs"])),
        /** The ref to move on success; absent computes and stops. */
        into: Schema.optional(Schema.String),
        no_fast_forward: Schema.optional(Schema.Boolean),
      }),
      success: MergeResult,
      error: [RefConflict, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.post("cherry-pick", "/cherry-pick", {
      params: RepoParam,
      payload: Schema.Struct({
        commit: Schema.String,
        onto: Schema.String,
        /** Who is picking; the original commit stays the author either way. */
        author: Schema.optional(SignatureWire),
        into: Schema.optional(Schema.String),
      }),
      success: ReplayOutcomeWire,
      error: [RefConflict, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.post("rebase", "/rebase", {
      params: RepoParam,
      payload: Schema.Struct({
        branch: Schema.String,
        onto: Schema.String,
        into: Schema.optional(Schema.String),
      }),
      success: ReplayOutcomeWire,
      error: [RefConflict, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.post("diff", "/diff", {
      params: RepoParam,
      payload: DiffRequest,
      success: DiffResponse,
      error: [RequestLimitExceeded, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("files", "/files", {
      params: RepoParam,
      query: { ref: Schema.optional(Schema.String), path: Schema.optional(Schema.String) },
      success: FilesResponse,
      error: [ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("file", "/file", {
      params: RepoParam,
      query: {
        ref: Schema.optional(Schema.String),
        path: Schema.String,
        encoding: Schema.optional(Encoding),
      },
      success: FileContent,
      error: [ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("object", "/object/:oid", {
      params: { ...RepoParam, oid: OidString },
      success: RawObjectResponse,
      error: ObjectNotFound,
    }),
  )
  .add(
    // The ref name has slashes, so it is a query parameter rather than a
    // path segment — `refs/heads/main` in a path would need escaping every
    // caller would get wrong.
    HttpApiEndpoint.get("policy", "/policy", {
      params: RepoParam,
      success: PolicyAnswer,
      // Unreadable rules refuse the read for the reason `Policy.rulesOf`
      // gives: a parse failure is the repository's stated protection still in
      // force, not an empty rule set.
      error: Invalid,
    }),
  )
  .add(
    HttpApiEndpoint.put("policyWrite", "/policy", {
      params: RepoParam,
      payload: PolicyRulesWrite,
      success: PolicyWritten,
      error: [RefConflict, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("archive", "/archive", {
      params: RepoParam,
      query: {
        ref: Schema.optional(Schema.String),
        /** `tar`, `zip`, or the default `tar.gz`. */
        format: Schema.optional(Schema.String),
        prefix: Schema.optional(Schema.String),
      },
      success: Schema.Uint8Array.pipe(
        HttpApiSchema.asUint8Array({ contentType: "application/octet-stream" }),
      ),
      error: [ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("reflog", "/reflog", {
      params: RepoParam,
      query: { ref: Schema.String },
      success: ReflogResponse,
    }),
  )
  .add(
    HttpApiEndpoint.post("grep", "/grep", {
      params: RepoParam,
      payload: GrepRequest,
      success: GrepResponse,
      error: [ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.post("gc", "/gc", {
      params: RepoParam,
      payload: GcRequestWire,
      success: GcReport,
      // `Invalid` when the repository lends its objects to a fork: refusing is
      // an answer the caller acts on, not a fault.
      error: [RequestLimitExceeded, ObjectNotFound, Invalid],
    }),
  )
  .add(
    // Registration, because a delivery engine nobody can subscribe to never
    // fires. The secret goes in and never comes back out.
    HttpApiEndpoint.post("webhookAdd", "/webhooks", {
      params: RepoParam,
      payload: NewSubscriberWire,
      success: WebhookWire,
      error: Invalid,
    }),
  )
  .add(
    HttpApiEndpoint.get("webhookList", "/webhooks", {
      params: RepoParam,
      success: WebhookList,
      // `Invalid` when the caller may not ask: where a repository sends its
      // pushes is administrative, not public.
      error: Invalid,
    }),
  )
  .add(
    HttpApiEndpoint.delete("webhookRemove", "/webhooks/:id", {
      params: { ...RepoParam, id: Schema.String },
      success: Deleted,
      // Where this repository sends what it holds is administrative, and
      // "you may not" is an answer this has to be able to give.
      error: Invalid,
    }),
  )
  .add(
    HttpApiEndpoint.get("commits", "/commits/:oid", {
      params: { ...RepoParam, oid: OidString },
      query: Cursor,
      success: CommitPage,
      // `Invalid` because a cursor or a limit that is not a whole number is
      // the client's mistake, and answering an empty page would hide it.
      error: [ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("history", "/history/:oid", {
      params: { ...RepoParam, oid: OidString },
      /** `path` is the point of the endpoint, so it is not optional. */
      query: { ...Cursor, path: Schema.String },
      success: HistoryPage,
      error: [ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.post("bisect", "/bisect", {
      params: RepoParam,
      /**
       * The caller keeps the marks and sends them back each time; there is no
       * session here, which is what lets a stateless server answer at all.
       */
      payload: Schema.Struct({
        bad: OidString,
        good: Schema.Array(OidString),
      }),
      success: BisectAnswer,
      error: [ObjectNotFound, Invalid],
    }),
  )
  .prefix("/:repo");

/**
 * This repository as a client of another one.
 *
 * A group of its own because these are the only endpoints that need the
 * remote registry, and because they are the only ones that leave the
 * process: everything in `repo` is answered from local storage, while every
 * one of these makes a request to a server it does not control and reports
 * what came back.
 */
const remotes = HttpApiGroup.make("remotes")
  .add(
    // Registration, because a fetch that has to be handed a URL and a token
    // every time is a fetch nothing can schedule. The credential goes in and
    // never comes back out.
    HttpApiEndpoint.post("remoteAdd", "/remotes", {
      params: RepoParam,
      payload: NewRemoteWire,
      success: RemoteWire,
      error: Invalid,
    }),
  )
  .add(
    HttpApiEndpoint.get("remoteList", "/remotes", {
      params: RepoParam,
      success: RemoteList,
      // As `webhookList`: administrative, not public.
      error: Invalid,
    }),
  )
  .add(
    HttpApiEndpoint.delete("remoteRemove", "/remotes/:name", {
      params: { ...RepoParam, name: Schema.String },
      success: Deleted,
      error: Invalid,
    }),
  )
  .add(
    HttpApiEndpoint.post("fetch", "/fetch", {
      params: RepoParam,
      payload: Schema.Struct({
        ...RemoteTarget,
        /** Ref names, short names, or `prefix*`; absent takes everything. */
        refs: Schema.optional(Schema.Array(Schema.String)),
        depth: Schema.optional(Schema.Finite),
      }),
      success: FetchResult,
      error: [RefConflict, PackCorrupt, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.post("push", "/push", {
      params: RepoParam,
      payload: Schema.Struct({
        ...RemoteTarget,
        refs: Schema.Array(
          Schema.Struct({
            /** A local ref or an oid. */
            local: Schema.String,
            /** Where it lands; absent means the same name. */
            remote: Schema.optional(Schema.String),
            delete: Schema.optional(Schema.Boolean),
          }),
        ),
        force: Schema.optional(Schema.Boolean),
        atomic: Schema.optional(Schema.Boolean),
      }),
      /**
       * Every requested ref gets a line, and a rejection is a value: a push
       * of five branches where one lost a race is four successes.
       */
      success: PushResult,
      error: [RequestLimitExceeded, PackCorrupt, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.post("pull", "/pull", {
      params: RepoParam,
      payload: Schema.Struct({
        ...RemoteTarget,
        /** A branch name or a full `refs/heads/…`. */
        branch: Schema.String,
        depth: Schema.optional(Schema.Finite),
      }),
      /**
       * `non-fast-forward` is the outcome this endpoint exists to be able to
       * report: the tracking ref moved, the branch did not, and which of a
       * merge or a rebase was wanted is not something a pull can guess.
       */
      success: PullResult,
      error: [RefConflict, PackCorrupt, ObjectNotFound, Invalid],
    }),
  )
  .prefix("/:repo");

/**
 * The hub over HTTP: what `refs/hub/*` holds, projected, plus one write.
 *
 * Reads answer from the same projections the CLI and the policy boundary
 * fold, so a browser and a replica describe one state. The single write
 * accepts a *pre-signed* event: the server holds no member's key and so
 * cannot author on anyone's behalf — signing happens wherever the key lives,
 * and this endpoint is the transport for the result, exactly as a git push
 * of the event ref would be.
 */
const hub = HttpApiGroup.make("hub")
  .add(
    HttpApiEndpoint.get("tasks", "/hub/tasks", {
      params: RepoParam,
      query: Cursor,
      success: HubTaskPage,
      error: [RequestLimitExceeded, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("pulls", "/hub/pulls", {
      params: RepoParam,
      query: Cursor,
      success: HubPullPage,
      error: [RequestLimitExceeded, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("sessions", "/hub/sessions", {
      params: RepoParam,
      query: Cursor,
      success: HubSessionPage,
      error: [RequestLimitExceeded, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("session", "/hub/sessions/:id", {
      params: { ...RepoParam, id: Schema.String },
      success: HubSessionDetail,
      error: [RequestLimitExceeded, ObjectNotFound, Invalid],
    }),
  )
  .add(
    // The trust projection's public half: who this repository answers to.
    // A read, not an enrolment door — grants and revocations stay signed
    // records on the log, exactly as `hub grant` writes them.
    HttpApiEndpoint.get("members", "/hub/members", {
      params: RepoParam,
      success: HubMembersResponse,
      error: [RequestLimitExceeded, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("pull", "/hub/pulls/:id", {
      params: { ...RepoParam, id: Schema.String },
      success: HubPullDetail,
      error: [RequestLimitExceeded, ObjectNotFound, Invalid],
    }),
  )
  .add(
    /**
     * Registered before `/hub/notes/:id`, and the order is load-bearing: a
     * note id is one ref path component, so `check` is a name a note could
     * have, and a parameter route declared first would swallow it.
     */
    HttpApiEndpoint.get("noteCheck", "/hub/notes/check", {
      params: RepoParam,
      query: {
        path: Schema.optional(Schema.String),
        base: Schema.optional(Schema.String),
        head: Schema.optional(Schema.String),
      },
      success: HubNoteCheck,
      error: [RequestLimitExceeded, AnchorResolutionFailure, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("notes", "/hub/notes", {
      params: RepoParam,
      query: { ...Cursor, path: Schema.optional(Schema.String) },
      success: HubNotePage,
      error: [RequestLimitExceeded, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.get("note", "/hub/notes/:id", {
      params: { ...RepoParam, id: Schema.String },
      success: HubNoteDetail,
      error: [RequestLimitExceeded, ObjectNotFound, Invalid],
    }),
  )
  .add(
    // The read an agent makes before editing a file: what somebody said must
    // stay true here, and whether it still holds against a revision.
    HttpApiEndpoint.get("why", "/hub/why", {
      params: RepoParam,
      query: { path: Schema.String, head: Schema.optional(Schema.String) },
      success: HubWhy,
      error: [RequestLimitExceeded, AnchorResolutionFailure, ObjectNotFound, Invalid],
    }),
  )
  .add(
    HttpApiEndpoint.post("append", "/hub/events", {
      params: RepoParam,
      payload: HubEventRequest,
      success: HubEventAppended,
      error: [RequestLimitExceeded, RefConflict, ObjectNotFound, Invalid],
    }),
  )
  .add(
    // Settling a pull request is one transition, not two requests: the base
    // advances to the exact approved head and the signed `pr.merged` record
    // lands beside it, both judged together before either ref moves.
    HttpApiEndpoint.post("merge", "/hub/pulls/:id/merge", {
      params: { ...RepoParam, id: Schema.String },
      payload: HubMergeRequest,
      success: HubMerged,
      error: [RequestLimitExceeded, RefConflict, ObjectNotFound, Invalid],
    }),
  )
  .prefix("/:repo");

export const api = HttpApi.make("git").add(repo).add(remotes).add(hub);

/**
 * Wire payloads mark an omitted option with `undefined`, while the domain
 * contracts mark it by leaving the property out. These request types are the
 * mutable middle ground: a handler starts from the required fields and adds
 * an optional one only when the payload actually carried it, so the domain
 * never has to wonder whether `undefined` was said or merely implied.
 */
type CommitRequest = {
  branch: string;
  tree: Oid;
  message: string;
  author: Signature;
  expected?: Oid | null | undefined;
};

type TagRequest = {
  name: string;
  target: string;
  message?: string;
  tagger?: Signature;
  force?: boolean;
};

type SetRefRequest = {
  name: string;
  to: string;
  expected?: Oid | null | undefined;
};

type MergeRequest = {
  ours: string;
  theirs: string;
  author: Signature;
  message?: string;
  strategy?: MergeStrategy;
  into?: string;
  expected?: Oid | null | undefined;
  noFastForward?: boolean;
};

type CherryPickRequest = {
  commit: string;
  onto: string;
  author?: Signature;
  into?: string;
  expected?: Oid | null | undefined;
};

type RebaseRequest = {
  branch: string;
  onto: string;
  into?: string;
  expected?: Oid | null | undefined;
};

type PatchOptions = {
  beforeName: string;
  afterName: string;
  context?: number;
};

type GcRequest = {
  dryRun?: boolean;
  repack?: boolean;
  reflogGrace?: number;
  exclude?: ReadonlySet<Oid>;
};

type PushRequest = {
  url: string;
  refs: ReadonlyArray<PushRef>;
  token?: string;
  force?: boolean;
  atomic?: boolean;
};

/** `StorageFailure` is a defect here: a 500 no caller can act on. */
export const handlers = HttpApiBuilder.group(api, "repo", (group) =>
  group
    .handle("create", ({ payload }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const branch = payload.branch ?? "main";
        yield* gateWrite(branch.startsWith("refs/") ? branch : `refs/heads/${branch}`);

        const built = yield* treeFor(repository, branch, payload).pipe(
          Effect.catchTag("StorageFailure", Effect.die),
        );
        const tree = built.tree;

        const request: CommitRequest = {
          author: signatureFrom(payload.author),
          branch,
          message: payload.message ?? "",
          tree,
        };
        if (payload.expected !== undefined) request.expected = payload.expected;
        // Otherwise the tip the tree was layered onto, so a caller who named
        // no expectation still gets the one implied by the files they sent.
        else if (built.from !== undefined) request.expected = built.from;

        const oid = yield* repository
          .commit(request)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return { oid, tree };
      }),
    )
    .handle("blob", ({ payload }) =>
      Effect.gen(function* () {
        // Writing objects moves no ref, so the policy boundary never sees it
        // and the guard's charge is deliberately coarse — a write being
        // `source.push` *or* `source.delete`, since it cannot read a push's
        // commands. Left at that, a credential scoped to delete a branch could
        // put unbounded content into the object store, which is the same gap
        // `CommitPack` closed by gating before it writes the body.
        yield* requireCapability("source.push");
        const repository = yield* Repository;
        const oid = yield* repository
          .writeBlob(decodeContent(payload.content, payload.encoding))
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return { oid };
      }),
    )
    .handle("readBlob", ({ params }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const data = yield* repository
          .readBlob(params.oid)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return { content: toBase64(data), encoding: "base64" as const, size: data.length };
      }),
    )
    .handle("tree", ({ payload }) =>
      Effect.gen(function* () {
        // As `blob` above: objects are written here and no ref moves.
        yield* requireCapability("source.push");
        const repository = yield* Repository;
        if (payload.entries !== undefined) {
          for (const entry of payload.entries) {
            if (
              !isGitlink(entry.mode) &&
              entry.oid !== EMPTY_TREE_OID &&
              !(yield* repository
                .contains(entry.oid)
                .pipe(Effect.catchTag("StorageFailure", Effect.die)))
            ) {
              return yield* new Invalid({
                field: "oid",
                reason: `tree entry '${entry.name}' references missing object '${entry.oid}'`,
              });
            }
          }
        }
        const oid = yield* (
          payload.entries === undefined
            ? writeFilesOf(repository, payload.base, payload.files ?? [])
            : repository.writeTree(payload.entries.map((entry) => ({ ...entry, oid: entry.oid })))
        ).pipe(Effect.catchTag("StorageFailure", Effect.die));
        return { oid };
      }),
    )
    .handle("readTree", ({ params }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const entries = yield* repository
          .readTree(params.oid)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return { entries };
      }),
    )
    .handle("read", ({ params }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const commit = yield* repository
          .readCommit(params.oid)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return commitView(params.oid, commit);
      }),
    )
    .handle("log", ({ params }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const commits = yield* Stream.runCollect(repository.log(params.oid, { limit: 50 })).pipe(
          Effect.catchTag("StorageFailure", Effect.die),
        );
        return { commits: commits.map((commit) => commitListItem(commit.oid, commit)) };
      }),
    )
    .handle("refs", () =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const refs = yield* repository.refs.pipe(Effect.catchTag("StorageFailure", Effect.die));
        const head = yield* repository.head.pipe(Effect.catchTag("StorageFailure", Effect.die));
        return { refs: refs.map(([name, oid]) => ({ name, oid })), head };
      }),
    )
    .handle("whoami", () =>
      Effect.gen(function* () {
        const stored = yield* readGenesis().pipe(
          Effect.mapError(
            () =>
              new Invalid({ field: "repo", reason: "the repository's identity could not be read" }),
          ),
        );

        // The projection the guard already folded, not a fresh one: it is the
        // state this request was authenticated against, so answering from
        // anything else would describe a different request than the one asked
        // about.
        const requester = yield* Effect.serviceOption(Auth.Requester);
        const who = Option.getOrUndefined(requester);

        // A delegated credential narrows what this *request* may do, and that
        // narrowing is the answer its holder is asking for — but only where
        // the guard actually authorized the signer. On the anonymous-read
        // fallback it reports the literal `repo.read` beside a real signer,
        // because the request was served as a public read rather than as that
        // member; taken as the credential's scope, a member holding
        // `source.push` on a public repository was told every push would be
        // refused, while the boundary would have accepted it. `principal` is
        // what separates the two: null there means nobody was authorized.
        const scoped = who?.principal === null ? undefined : who?.capabilities;

        const held =
          stored === null
            ? Whoami.withoutMembership(
                "this repository has no genesis, so it has no membership: writes are refused unless the host serves --open",
              )
            : who === undefined || who.signer === null
              ? Whoami.withoutMembership(
                  "this request proved possession of no key; present a credential to be told more",
                )
              : Whoami.standingOf(who.projection, who.signer, new Date(), scoped);

        // Fails closed on unreadable rules, for the reason `Policy.rulesOf`
        // gives: rules that will not parse leave the repository's stated
        // protection in force. Answered as "no rules" instead, this would tell
        // a caller a protected branch was open at the moment storage was least
        // trustworthy — and unlike a refusal, an answer gets acted on.
        return yield* Whoami.answer({
          subject: who?.signer ?? null,
          repoId: stored === null ? null : stored.genesis.repoId,
          // The empty projection a genesis-less repository carries is not a
          // membership view, and answering freshness against it produced a
          // `trust` block here where the CLI, handed no projection at all,
          // reports none. Two answers to one question is the drift this
          // shares an implementation to avoid.
          projection: stored === null ? null : (who?.projection ?? null),
          held,
        }).pipe(
          Effect.catchTags({
            ObjectNotFound: () =>
              new Invalid({
                field: "policy",
                reason: "the repository's branch rules could not be read",
              }),
            StorageFailure: () =>
              new Invalid({
                field: "policy",
                reason: "the repository's branch rules could not be read",
              }),
          }),
        );
      }),
    )
    .handle("branches", ({ query }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const refs = yield* repository.refs.pipe(Effect.catchTag("StorageFailure", Effect.die));
        // Sorted, because a cursor over an unstable order skips rows: two
        // requests must see the same sequence.
        const branches = refs
          .filter(([name]) => name.startsWith("refs/heads/"))
          .map(([name, oid]) => ({ name, oid }))
          .sort((left, right) => left.name.localeCompare(right.name));
        return page(branches, query);
      }),
    )
    .handle("branch", ({ payload }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        yield* gateWrite(`refs/heads/${payload.name}`);
        const oid = yield* repository
          .branch({ ...payload, base: revisionOf(payload.base) })
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return { name: `refs/heads/${payload.name}`, oid };
      }),
    )
    .handle("tagCreate", ({ payload }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        // `force` drops `Repository.tag`'s create-only compare-and-swap, which
        // is re-pointing a published tag at an arbitrary commit — the thing
        // receive-pack charges `source.force-push` for. Gating it as an
        // ordinary write let a member with `source.push` do it here instead.
        yield* gateWrite(`refs/tags/${payload.name}`, payload.force === true);
        const request: TagRequest = { name: payload.name, target: payload.target };
        if (payload.message !== undefined) request.message = payload.message;
        if (payload.tagger !== undefined) request.tagger = signatureFrom(payload.tagger);
        if (payload.force !== undefined) request.force = payload.force;
        return yield* repository.tag(request).pipe(Effect.catchTag("StorageFailure", Effect.die));
      }),
    )
    .handle("tags", ({ query }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const refs = yield* repository.refs.pipe(Effect.catchTag("StorageFailure", Effect.die));
        const tags = refs
          .filter(([name]) => name.startsWith("refs/tags/"))
          .map(([name, oid]) => ({ name, oid }))
          .sort((left, right) => left.name.localeCompare(right.name));
        return page(tags, query);
      }),
    )
    .handle("tagRead", ({ params }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const tag = yield* repository
          .readTag(params.oid)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return { object: tag.object, type: tag.type, tag: tag.tag, message: tag.message };
      }),
    )
    .handle("tagRemove", ({ params }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        // Applied under the value it was judged against, like every other
        // gated write: `deleteTag` takes a name and nothing else, so a tag
        // re-pointed between the decision and the delete would be removed at
        // a value the policy boundary never saw. `receive` is the delete that
        // carries a compare-and-swap.
        const judged = yield* gateOne({
          name: `refs/tags/${params.name}`,
          value: null,
          reason: "tag: delete",
        });
        // Whether there was anything to delete, asked before the delete and
        // through `resolve`. `receive` reports `from` as the value the command
        // was *judged* against, which for a symbolic ref is `null` — so a
        // symbolic tag was removed and the answer said it had not been.
        const existed = yield* repository
          .resolve(`refs/tags/${params.name}`)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        const results = yield* repository.receive([judged]).pipe(
          Effect.catchTags({
            StorageFailure: Effect.die,
            // A hook refusing a deletion is the repository saying no, not
            // this server failing — and these endpoints can say so now.
            HookRejected: (error) => new Invalid({ field: "name", reason: error.message }),
          }),
        );
        const outcome = results.at(0);
        if (outcome !== undefined && !outcome.ok) {
          return yield* new Invalid({
            field: "name",
            reason: outcome.reason ?? `refs/tags/${params.name} moved while it was being deleted`,
          });
        }
        // `undefined` is "the store returned no result for a command we
        // submitted", which is not "it was deleted": reading it as `true`
        // would report a removal that never happened.
        return { deleted: outcome !== undefined && existed !== null };
      }),
    )
    .handle("fsck", () =>
      Effect.gen(function* () {
        // Charged like `gc`, for the same reason and not for `gc`'s reason:
        // this changes nothing, and it reads every object in the store. That
        // is the whole cost, and it has no ref for a gate to hang off, so
        // anybody who could push could drive a full-store scan in a loop. The
        // guard already keeps it off the anonymous path; this keeps it off the
        // contributor's.
        yield* requireCapability("repo.admin");
        const repository = yield* Repository;
        const report = yield* repository.fsck.pipe(Effect.catchTag("StorageFailure", Effect.die));
        return {
          checked: report.checked,
          ok: report.problems.length === 0 && report.danglingRefs.length === 0,
          problems: report.problems,
          dangling_refs: report.danglingRefs,
        };
      }),
    )
    .handle("branchRemove", ({ params }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        // Under the judged value, for the reason `tagRemove` gives: a branch
        // that moved between the decision and the delete would otherwise lose
        // a push the boundary never judged.
        const judged = yield* gateOne({
          name: `refs/heads/${params.name}`,
          value: null,
          reason: "delete",
        });
        // As in `tagRemove`: asked before the delete and through `resolve`, so
        // a symbolic branch is not reported as one that was never there.
        const existed = yield* repository
          .resolve(`refs/heads/${params.name}`)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        const results = yield* repository.receive([judged]).pipe(
          Effect.catchTags({
            StorageFailure: Effect.die,
            // A hook refusing a deletion is the repository saying no, not
            // this server failing — and these endpoints can say so now.
            HookRejected: (error) => new Invalid({ field: "name", reason: error.message }),
          }),
        );
        const outcome = results.at(0);
        if (outcome !== undefined && !outcome.ok) {
          return yield* new Invalid({
            field: "name",
            reason: outcome.reason ?? `refs/heads/${params.name} moved while it was being deleted`,
          });
        }
        // As in `tagRemove`: a missing result is not a deletion.
        return { deleted: outcome !== undefined && existed !== null };
      }),
    )
    .handle("reset", ({ payload }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        // Through the policy boundary, not around it. This endpoint moves a
        // ref to an arbitrary value, which is every rule that boundary
        // exists for — genesis immutability, hub append-only, protected
        // branches — and reaching `setRef` directly skipped all of them.
        // A raw oid is a legal target here — `setRef` takes one — and not
        // every ref store resolves one, so it is recognised before asking.
        const target = isOid(payload.to)
          ? payload.to
          : yield* repository
              .resolve(refNameOf(payload.to))
              .pipe(Effect.catchTag("StorageFailure", Effect.die));
        if (target === null) {
          return yield* new Invalid({ field: "to", reason: `unknown revision '${payload.to}'` });
        }

        // A reset moves a ref; an oid names nothing that moves.
        if (isOid(payload.ref)) {
          return yield* new Invalid({
            field: "ref",
            reason: "a reset moves a ref, not an object id",
          });
        }

        // Short spellings qualify here, once, so the gate and the write name
        // the same ref — the merge handler's rule.
        const ref = refNameOf(payload.ref);

        // The judged update carries the value the decision was made against,
        // and it is that value the write is applied under: deciding on one
        // state and writing against another is the race the boundary exists
        // to close.
        const judged = yield* gateOne({
          name: ref,
          value: target,
          expected: payload.expected,
        });

        // The *resolved* oid, not the name it was resolved from: handing
        // `setRef` the name would resolve it a second time, and a source ref
        // that moved in between would land a value the policy never saw.
        const request: SetRefRequest = { name: ref, to: target };
        if (judged.expected !== undefined) request.expected = judged.expected;
        const moved = yield* repository
          .setRef(request)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return moved;
      }),
    )
    .handle("merge", ({ payload }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const request: MergeRequest = {
          ours: revisionOf(payload.ours),
          theirs: revisionOf(payload.theirs),
          author: signatureFrom(payload.author),
        };
        if (payload.message !== undefined) request.message = payload.message;
        if (payload.strategy !== undefined) request.strategy = payload.strategy;
        // Objects are written whether or not `into` is set — a merge produces
        // a commit and a tree either way — and without `into` no ref moves, so
        // `gateWrite` below never runs and nothing else charges it. The same
        // gap `blob` and `tree` were closed for.
        yield* requireCapability("source.push");
        // Merge returns commit ids and conflict paths, which disclose content.
        yield* requireRead();
        if (payload.no_fast_forward !== undefined) request.noFastForward = payload.no_fast_forward;
        // A merge *into a third branch* is a rewrite: the result is a commit
        // over `ours` and `theirs`, and nothing makes it contain what `into`
        // currently holds. Only merging into one of its own sides is the
        // fast-forward-or-descend transition an ordinary push is.
        //
        // The *qualified* name goes to both the gate and the write. Judged
        // qualified and written raw, `into: "main"` was gated as
        // `refs/heads/main` and written to a top-level ref called `main`: the
        // branch never moved and the response said it had.
        if (payload.into !== undefined) {
          const into = yield* branchRefOf(payload.into);
          request.into = into;
          // Compared as *revisions*, not as names. `ours` and `theirs` take
          // anything `merge` can resolve — an oid, a tag, a tracking ref — so
          // comparing the spellings charged `source.force-push` for a merge
          // into one of its own sides whenever the side happened to be
          // written another way, and refused it to a member holding only
          // `source.push`. An `into` that does not exist yet holds nothing
          // that a merge could discard.
          const judged = yield* discards(into, [request.ours, request.theirs]);
          yield* gateWrite(into, judged.rewrites);
          request.expected = judged.swap;
        }
        const outcome = yield* repository
          .merge(request)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return outcome;
      }),
    )
    .handle("cherry-pick", ({ payload }) =>
      Effect.gen(function* () {
        // As `merge` above: a cherry-pick writes a commit with or without a
        // branch to land it on, and returns commit ids and conflict paths.
        yield* requireCapability("source.push");
        yield* requireRead();
        const request: CherryPickRequest = {
          commit: revisionOf(payload.commit),
          onto: revisionOf(payload.onto),
        };
        if (payload.author !== undefined) request.author = signatureFrom(payload.author);
        // Qualified once, for the gate and the write alike; see `merge` above.
        // And a rewrite only when there is something to rewrite: an `into`
        // that does not exist yet holds nothing a replay could discard, and
        // charging `source.force-push` for it refused the readme's own
        // contributor set a branch they were creating.
        if (payload.into !== undefined) {
          request.into = yield* branchRefOf(payload.into);
          const judged = yield* discards(request.into, [request.onto]);
          yield* gateWrite(request.into, judged.rewrites);
          request.expected = judged.swap;
        }
        return yield* cherryPick(request).pipe(Effect.catchTag("StorageFailure", Effect.die));
      }),
    )
    .handle("rebase", ({ payload }) =>
      Effect.gen(function* () {
        // As `merge` above: a rebase writes its replayed commits either way,
        // and returns commit ids and conflict paths.
        yield* requireCapability("source.push");
        yield* requireRead();
        const request: RebaseRequest = {
          branch: revisionOf(payload.branch),
          onto: revisionOf(payload.onto),
        };
        // As `cherry-pick` above.
        if (payload.into !== undefined) {
          request.into = yield* branchRefOf(payload.into);
          const judged = yield* discards(request.into, [request.onto]);
          yield* gateWrite(request.into, judged.rewrites);
          request.expected = judged.swap;
        }
        return yield* rebase(request).pipe(Effect.catchTag("StorageFailure", Effect.die));
      }),
    )
    .handle("diff", ({ payload }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;

        const before = yield* treeOfRef(repository, payload.from);
        const after = yield* treeOfRef(repository, payload.to);

        const listing = (tree: Oid) =>
          repository.listFiles(tree).pipe(
            Effect.catchTag("StorageFailure", Effect.die),
            Effect.map((files) => new Map(files.map((file) => [file.path, file]))),
          );
        const from = yield* listing(before);
        const to = yield* listing(after);

        // A gitlink is a commit in another repository: there is no content
        // here to diff, and reading it as a blob fails on an object this
        // repository does not have.
        const content = (path: string) =>
          !isGitlink(from.get(path)?.mode ?? "") && !isGitlink(to.get(path)?.mode ?? "");

        const paths = [...new Set([...from.keys(), ...to.keys()])]
          .filter((path) => under(path, payload.path))
          .filter(content)
          .sort();

        const MAX_DIFF_PATHS = 2_000;
        const MAX_DIFF_BLOB_BYTES = 1024 * 1024;
        const MAX_DIFF_TOTAL_BYTES = 8 * 1024 * 1024;
        if (paths.length > MAX_DIFF_PATHS) {
          return yield* new RequestLimitExceeded({
            budget: "diff.paths",
            limit: MAX_DIFF_PATHS,
          });
        }

        const patchMemo = new Map<string, { readonly binary: boolean; readonly patch: string }>();
        let totalPatchBytes = 0;
        const files: Array<{
          readonly path: string;
          readonly status: "added" | "removed" | "modified";
          readonly binary: boolean;
          readonly patch: string;
        }> = [];

        for (const path of paths) {
          const old = from.get(path);
          const now = to.get(path);
          // The mode is part of what changed: a `chmod +x` moves no bytes,
          // so comparing oids alone reported nothing at all for it and the
          // diff came back empty for a commit that plainly changed something.
          if (old?.oid === now?.oid && old?.mode === now?.mode) continue;

          const status = old === undefined ? "added" : now === undefined ? "removed" : "modified";
          const memoKey = `${old?.oid ?? ""}:${now?.oid ?? ""}`;
          const cached = patchMemo.get(memoKey);
          if (cached !== undefined) {
            totalPatchBytes += cached.patch.length;
            if (totalPatchBytes > MAX_DIFF_TOTAL_BYTES) {
              return yield* new RequestLimitExceeded({
                budget: "diff.bytes",
                limit: MAX_DIFF_TOTAL_BYTES,
              });
            }
            files.push({ path, status, binary: cached.binary, patch: cached.patch });
            continue;
          }

          const read = (oid: Oid | undefined) =>
            oid === undefined
              ? Effect.succeed(new Uint8Array(0))
              : repository.readBlob(oid).pipe(Effect.catchTag("StorageFailure", Effect.die));

          const oldBytes = yield* read(old?.oid);
          const newBytes = yield* read(now?.oid);

          // Oversized or binary blobs are reported without building a text patch.
          if (
            oldBytes.length > MAX_DIFF_BLOB_BYTES ||
            newBytes.length > MAX_DIFF_BLOB_BYTES ||
            isBinary(oldBytes) ||
            isBinary(newBytes)
          ) {
            patchMemo.set(memoKey, { binary: true, patch: "" });
            files.push({ path, status, binary: true, patch: "" });
            continue;
          }

          const options: PatchOptions = { beforeName: path, afterName: path };
          if (payload.context !== undefined) options.context = payload.context;

          const patch = unified(decoder.decode(oldBytes), decoder.decode(newBytes), options);
          totalPatchBytes += patch.length;
          if (totalPatchBytes > MAX_DIFF_TOTAL_BYTES) {
            return yield* new RequestLimitExceeded({
              budget: "diff.bytes",
              limit: MAX_DIFF_TOTAL_BYTES,
            });
          }
          patchMemo.set(memoKey, { binary: false, patch });
          files.push({ path, status, binary: false, patch });
        }

        return { files };
      }),
    )
    .handle("files", ({ query }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const tree = yield* treeOfRef(repository, query.ref);
        const root =
          query.path === undefined || query.path === ""
            ? tree
            : yield* subtreeAt(repository, tree, query.path);
        const files = yield* repository
          .listFiles(root, query.path === undefined ? {} : { prefix: query.path })
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return { files };
      }),
    )
    .handle("file", ({ query }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const tree = yield* treeOfRef(repository, query.ref);
        const entry = yield* repository
          .findPath(tree, query.path)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        if (entry === null || isTree(entry.mode)) {
          return yield* new ObjectNotFound({ oid: query.path });
        }
        const data = yield* repository
          .readBlob(entry.oid)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        // Text on request, and binary refused rather than decoded into
        // mojibake: the caller asked for UTF-8, so a byte stream that is not
        // text is an answer, not a corruption.
        if (query.encoding === "utf8" && isBinary(data)) {
          return yield* new Invalid({
            field: "path",
            reason: `'${query.path}' is binary; read it as base64`,
          });
        }
        const text = query.encoding === "utf8";
        return {
          path: query.path,
          mode: entry.mode,
          oid: entry.oid,
          content: text ? decoder.decode(data) : toBase64(data),
          encoding: text ? ("utf8" as const) : ("base64" as const),
          size: data.length,
        };
      }),
    )
    .handle("object", ({ params }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        // On a fork borrowing objects through alternates, serve an object by
        // OID only if it is reachable from this fork's own refs/HEAD.
        if (
          (yield* repository.hasAlternates.pipe(Effect.catchTag("StorageFailure", Effect.die))) &&
          !(yield* repository
            .isReachable(params.oid)
            .pipe(Effect.catchTag("StorageFailure", Effect.die)))
        ) {
          return yield* new ObjectNotFound({ oid: params.oid });
        }
        const object = yield* repository
          .readObject(params.oid)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return {
          oid: params.oid,
          type: object.type,
          size: object.data.length,
          content: toBase64(object.data),
          encoding: "base64" as const,
        };
      }),
    )
    .handle("policy", () =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const rules = yield* Policy.rulesOf().pipe(
          Effect.catchTag("ObjectNotFound", () =>
            Effect.fail(
              new Invalid({
                field: "policy",
                reason: "the repository's branch rules could not be read",
              }),
            ),
          ),
        );
        const ref = yield* repository.resolve(Policy.RULES_REF);
        return { rules, ref };
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("policyWrite", ({ payload }) =>
      Effect.gen(function* () {
        // `policy.write`'s door, exactly as a push of `refs/meta/policy`
        // meets it: `source.push` holders may not rewrite the protection
        // they are subject to.
        yield* gateWrite(Policy.RULES_REF);
        const repository = yield* Repository;
        const current = yield* repository.resolve(Policy.RULES_REF);
        // A field the client did not send is one it did not know about, so it
        // keeps whatever the repository already had — never the default. This
        // is a `PUT` of the whole document, and reading an absent field as the
        // default let a client built before the field existed silently turn off
        // a merge queue somebody had enabled, and be told 200 for it.
        const held = yield* Policy.rulesOf().pipe(
          // Unreadable rules are what `policy.write` is for repairing, and
          // there is nothing to preserve from a document nobody can parse.
          Effect.catchTags({
            Invalid: () => Effect.succeed(Policy.OPEN),
            ObjectNotFound: () => Effect.succeed(Policy.OPEN),
          }),
        );
        const rules: Policy.Rules = {
          ...payload,
          queueCandidates: payload.queueCandidates ?? held.queueCandidates,
          // Clamped by the same rule that reads the file back, so what this
          // answers with is what the repository will enforce.
          queueDepth: Policy.clampDepth(payload.queueDepth ?? held.queueDepth),
          // Absent is unchanged, as above: a client that predates these must
          // neither switch a branch to tip-only checks nor reopen its direct
          // path by not mentioning them.
          queueChecks: payload.queueChecks ?? held.queueChecks,
          queueOnly: payload.queueOnly ?? held.queueOnly,
          // As `queueCandidates`: absent is unchanged, never the default. A
          // client that predates the field must not close a repository's inbox
          // — or reopen one somebody closed — by not mentioning it.
          inbox: payload.inbox ?? held.inbox,
          // Absent from the HTTP document for the same reason `queueCandidates`
          // once was: a client that does not know the field must not turn it off.
          externalReview: held.externalReview ?? null,
        };
        const blob = yield* repository.writeBlob(Policy.encodeRules(rules));
        const tree = yield* repository.writeTree([
          { mode: "100644", name: Policy.RULES_PATH, oid: blob },
        ]);
        const commit = yield* repository.commitTree({
          tree,
          parents: current === null ? [] : [current],
          message: "policy\n",
          author: signatureFrom(undefined),
        });
        yield* repository.setRef({ name: Policy.RULES_REF, to: commit, expected: current });
        return { rules, commit };
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("archive", ({ query }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const tree = yield* treeOfRef(repository, query.ref);
        const format: ArchiveFormat =
          query.format === "tar" || query.format === "zip" ? query.format : "tar.gz";
        const stream = yield* (
          query.prefix === undefined
            ? archiveTree({ tree, format })
            : archiveTree({ tree, format, prefix: query.prefix })
        ).pipe(Effect.catchTag("StorageFailure", Effect.die));
        // Streamed, not buffered: the declaration promises bytes, and this is
        // how a repository-sized answer keeps that promise.
        return HttpServerResponse.stream(stream, { contentType: ARCHIVE_TYPES[format] });
      }),
    )
    .handle("reflog", ({ query }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const entries = yield* repository
          .reflog(refNameOf(query.ref))
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return {
          entries: entries.map((entry) => ({
            from: entry.from,
            to: entry.to,
            at: entry.at.toISOString(),
            message: entry.message,
          })),
        };
      }),
    )
    .handle("grep", ({ payload }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const ref = payload.ref === undefined ? undefined : revisionOf(payload.ref);
        return yield* repository
          .search({
            ref,
            pattern: payload.pattern,
            path: payload.path,
            fixed: payload.fixed,
            ignoreCase: payload.ignore_case,
            maxMatches: payload.max_matches,
          })
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
      }),
    )
    .handle("gc", ({ payload }) =>
      Effect.gen(function* () {
        // Irreversible, and charged accordingly: this deletes objects and
        // rewrites packs, and a `--reflog-grace 0` collection takes the record
        // of where a branch was with them. Every other verb that reaches the
        // object store this hard is behind a ref gate; this one has no ref.
        yield* requireCapability("repo.admin");
        const repository = yield* Repository;
        const request: GcRequest = {};
        if (payload.dry_run !== undefined) request.dryRun = payload.dry_run;
        if (payload.repack !== undefined) request.repack = payload.repack;
        // Clamped: a negative grace would put the cutoff in the future and
        // expire every entry, which is `0` said confusingly.
        if (payload.reflog_grace_ms !== undefined) {
          request.reflogGrace = Math.max(0, payload.reflog_grace_ms);
        }
        // Redaction's other half: a tombstoned payload is still named by its
        // own event's tree, so it survives reachability unless excluded here.
        //
        // Computed for a dry run too, though it deletes nothing. A dry run
        // exists to predict the real one, and skipping the set to save a trust
        // fold made it predict the wrong answer: a tombstoned payload was
        // reported as reachable and "would remove 0", and the same call
        // without `dry_run` removed it.
        request.exclude = yield* Redaction.excluded().pipe(
          Effect.catchTag("StorageFailure", Effect.die),
        );
        const report = yield* repository
          .gc(request)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return {
          scanned: report.scanned,
          reachable: report.reachable,
          removed: report.removed,
          retained: report.retained,
          packed: report.packed ?? null,
          repack_skipped: report.repackSkipped ?? null,
        };
      }),
    )
    .handle("webhookAdd", ({ payload }) =>
      Effect.gen(function* () {
        // Where this repository sends what it holds is an administrative
        // question, and nothing about it moves a ref for the boundary to judge.
        yield* requireCapability("repo.admin");
        const subscribers = yield* Subscribers;
        const added = yield* subscribers
          .add(payload)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return redact(added);
      }),
    )
    .handle("webhookList", () =>
      Effect.gen(function* () {
        // Charged what registering one is charged. Listing looks like a read
        // and is not: what it hands back is every receiver's delivery URL —
        // where this repository's pushes are already being sent, and often an
        // internal address that was never meant to be published. On a
        // repository nobody granted `repo.read`, which is how an open-source
        // repository is served, it was readable by anyone who could reach it.
        yield* requireCapability("repo.admin");
        const subscribers = yield* Subscribers;
        const rows = yield* subscribers.list.pipe(Effect.catchTag("StorageFailure", Effect.die));
        return { webhooks: rows.map(redact) };
      }),
    )
    .handle("webhookRemove", ({ params }) =>
      Effect.gen(function* () {
        // Where this repository sends what it holds is an administrative
        // question, and nothing about it moves a ref for the boundary to judge.
        yield* requireCapability("repo.admin");
        const subscribers = yield* Subscribers;
        const deleted = yield* subscribers
          .remove(params.id)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return { deleted };
      }),
    )
    .handle("commits", ({ params, query }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        const limits = bounds(query);
        if (limits === null) {
          return yield* new Invalid({
            field: "limit",
            reason: "cursor and limit must be whole numbers",
          });
        }
        if (limits.beyond) {
          return yield* new Invalid({
            field: "cursor",
            reason: `paging stops at ${CURSOR_MAX}; narrow the query instead`,
          });
        }
        const { size, start } = limits;
        // Walk only as far as this page needs, plus one to answer `has_more`.
        const walked = yield* Stream.runCollect(
          repository.log(params.oid, { limit: start + size + 1 }),
        ).pipe(Effect.catchTag("StorageFailure", Effect.die));
        return page(
          walked.map((commit) => commitListItem(commit.oid, commit)),
          query,
        );
      }),
    )
    .handle("history", ({ params, query }) =>
      Effect.gen(function* () {
        const limits = bounds(query);
        if (limits === null) {
          return yield* new Invalid({
            field: "limit",
            reason: "cursor and limit must be whole numbers",
          });
        }
        if (limits.beyond) {
          return yield* new Invalid({
            field: "cursor",
            reason: `paging stops at ${CURSOR_MAX}; narrow the query instead`,
          });
        }
        const { size, start } = limits;
        // Same bound as `commits`: a path history walks the whole graph to
        // find its next entry, so taking only what the page needs matters
        // more here than it does for a plain log.
        const walked = yield* Stream.runCollect(
          pathHistory(params.oid, query.path, { limit: start + size + 1 }),
        ).pipe(Effect.catchTag("StorageFailure", Effect.die));
        return page([...walked], query);
      }),
    )
    .handle("bisect", ({ payload }) =>
      bisectNext({ bad: payload.bad, good: payload.good }).pipe(
        Effect.catchTag("StorageFailure", Effect.die),
      ),
    ),
);

export const remoteHandlers = HttpApiBuilder.group(api, "remotes", (group) =>
  group
    .handle("remoteAdd", ({ payload }) =>
      Effect.gen(function* () {
        // Where this repository sends what it holds is an administrative
        // question, and nothing about it moves a ref for the boundary to judge.
        yield* requireCapability("repo.admin");
        const registry = yield* Remotes;
        // `refs` is optional on the wire and not in the registry: absent means
        // everything the mode carries, and saying so once here keeps every
        // reader from having to know that.
        const asked: RemoteRequest = { name: payload.name, url: payload.url };
        if (payload.credential !== undefined) asked.credential = payload.credential;
        if (payload.key !== undefined) asked.key = payload.key;
        if (payload.sync !== undefined) {
          asked.sync = { mode: payload.sync.mode, refs: payload.sync.refs ?? [] };
        }
        const added = yield* registry
          .add(asked)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return redactRemote(added);
      }),
    )
    .handle("remoteList", () =>
      Effect.gen(function* () {
        // As `webhookList`: every remote's URL, whether it holds a credential,
        // and the standing instruction that says what this repository sends
        // there. Administrative either way, and charged like the registration
        // that put it there.
        yield* requireCapability("repo.admin");
        const registry = yield* Remotes;
        const rows = yield* registry.list.pipe(Effect.catchTag("StorageFailure", Effect.die));
        return { remotes: rows.map(redactRemote) };
      }),
    )
    .handle("remoteRemove", ({ params }) =>
      Effect.gen(function* () {
        // Where this repository sends what it holds is an administrative
        // question, and nothing about it moves a ref for the boundary to judge.
        yield* requireCapability("repo.admin");
        const registry = yield* Remotes;
        const deleted = yield* registry
          .remove(params.name)
          .pipe(Effect.catchTag("StorageFailure", Effect.die));
        return { deleted };
      }),
    )
    .handle("fetch", ({ payload }) =>
      Effect.gen(function* () {
        // Negotiation is a disclosure. `Sync.fetchFrom` offers a `have` line
        // for every local ref, so pointing this at a URL of the caller's
        // choosing hands that URL the commit oids of a read-restricted
        // repository — and `source.push` does not carry `repo.read`. The
        // remote need not even be registered, so `remoteAdd`'s own charge is
        // not the one standing behind this.
        yield* requireRead();
        const target = yield* remoteFor(payload);
        if (target.credential !== null) {
          yield* requireCapability("repo.admin");
        }
        // A fetch writes this repository's tracking refs, so it is a write.
        // Both namespaces it can reach, not only the tracking one: `Sync`
        // rewrites `refs/heads/*` into `refs/remotes/<name>/*` and leaves tag
        // names exactly as the remote spelled them, so gating tracking alone
        // let `refs/tags/*` in past the policy boundary.
        yield* gateWrite(`refs/remotes/${target.name}/*`);
        // Tags are asked about rather than demanded. A repository protecting
        // `refs/tags/*` still has tracking refs to update, and refusing the
        // whole verb for the half it may not do left it unable to replicate at
        // all — a stronger rule than the one the operator wrote. The tags it
        // did not take are visible in the answer, which lists what moved.
        const tags = yield* Policy.gateWrite("refs/tags/*").pipe(
          Effect.orElseSucceed(() => "the repository's policy could not be evaluated"),
        );
        // `fetchFrom` declares its options as possibly-undefined and treats an
        // absent value and an undefined one the same way.
        const fetched = yield* fetchFrom({
          remote: target.name,
          url: target.url,
          credential: target.credential,
          refs: payload.refs,
          depth: payload.depth,
          tags: tags === null,
        });
        return { remote: target.name, refs: fetched.refs, objects: fetched.objects };
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("push", ({ payload }) =>
      Effect.gen(function* () {
        // Sending this repository's objects to a URL of the caller's choosing
        // is a *read* of everything named, and `source.push` does not imply
        // `repo.read`: a credential scoped exactly as the readme shows for a
        // contributor could otherwise copy a read-restricted repository out.
        yield* requireCapability("source.push");
        yield* requireRead();
        const target = yield* remoteFor(payload);
        if (target.credential !== null) {
          yield* requireCapability("repo.admin");
        }
        const request: PushRequest = {
          url: target.url,
          refs: payload.refs.map((ref): PushRef => {
            const remote = ref.remote ?? refNameOf(ref.local);
            const local = refNameOf(ref.local);
            return ref.delete === undefined
              ? { local, remote }
              : { local, remote, delete: ref.delete };
          }),
        };
        if (target.credential !== null) request.token = target.credential;
        if (payload.force !== undefined) request.force = payload.force;
        if (payload.atomic !== undefined) request.atomic = payload.atomic;
        const results = yield* pushToRemote(request);
        return {
          refs: results.map((result) => ({
            ref: result.ref,
            ok: result.ok,
            reason: result.reason ?? null,
          })),
        };
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("pull", ({ payload }) =>
      Effect.gen(function* () {
        // A pull is a fetch with a branch move on the end; the disclosure
        // `fetch` above describes is the same one.
        yield* requireRead();
        const target = yield* remoteFor(payload);
        if (target.credential !== null) {
          yield* requireCapability("repo.admin");
        }
        // A pull moves a local branch, which is the same transition a push
        // makes and has to meet the same rules — a protected branch is not
        // less protected because the commits arrived over a remote.
        yield* gateWrite(refNameOf(payload.branch));
        // And the fetch underneath it, which writes tracking refs. Not tags:
        // a pull asks for one branch by name, so it never takes any — and
        // gating a namespace it cannot write left a repository that protects
        // `refs/tags/*` unable to pull at all.
        yield* gateWrite(`refs/remotes/${target.name}/*`);
        // `pull` declares `depth` as possibly-undefined and treats an absent
        // value and an undefined one the same way.
        return yield* pull({ target, branch: payload.branch, depth: payload.depth });
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    ),
);

/**
 * One pull request as the listing carries it.
 *
 * `checks.passed` is about the *current* head — a green run of a superseded
 * revision says nothing about what would merge — and is vacuously true when
 * nothing has reported, because "no checks configured" and "checks failing"
 * must not read the same. Which checks a merge actually requires is policy
 * (`requiredChecks`), answered by `/whoami`; this is the observation, not the
 * rule.
 */
const pullSummary = (pull: ProjectedPull, mergeable: HubMergeable): HubPullSummary => {
  // The status badge speaks only for the revision under review: a new head
  // arrives with no checks, not with the last head's green ones. History
  // stays in the detail's `checkList`, labeled with the head it ran against.
  const onHead = latestChecks(pull);
  return {
    id: pull.id,
    title: pull.title,
    base: pull.base,
    head: pull.head,
    state: pull.state,
    author: pull.author,
    approvals: pullApprovals(pull).length,
    checks: {
      total: onHead.length,
      passed: onHead.every((check) => check.status === "success"),
    },
    threads: {
      total: pull.threads.length,
      unresolved: pull.threads.filter((thread) => !thread.resolved).length,
    },
    mergeable,
    at: pull.at.toISOString(),
  };
};

/** The latest report per check name, for the current proposed revision. */
const latestChecks = (pull: ProjectedPull): ReadonlyArray<ProjectedPull["checks"][number]> => {
  const latest = new Map<string, ProjectedPull["checks"][number]>();
  for (const check of pull.checks) {
    if (check.head === pull.head) latest.set(check.name, check);
  }
  return [...latest.values()];
};

/**
 * Whether the repository would settle this pull request now, and every rule
 * still in the way when it would not — the same questions the merge
 * endpoint asks at execution time, answered ahead of it so the UI's Merge
 * button states the server's judgment rather than reconstructing it.
 */
const mergeability = Effect.fn("Api.mergeability")(function* (pull: ProjectedPull) {
  const repository = yield* Repository;
  const reasons: Array<string> = [];
  if (pull.state !== "open") {
    reasons.push(`the pull request is ${pull.state}`);
    return { ok: false, reasons };
  }
  if (pull.head === null) {
    reasons.push("the pull request proposes no revision");
    return { ok: false, reasons };
  }

  const baseTip = yield* repository.readRef(pull.base);
  if (baseTip !== null && !(yield* repository.isAncestor(baseTip, pull.head))) {
    reasons.push(`${pull.base} holds commits the proposed revision does not contain`);
  }

  // Unreadable rules refuse nothing here — they refuse at the gate — but
  // reporting "mergeable" on the strength of rules that would not parse
  // would be a lie, so the read fails closed into a reason instead.
  const rules = yield* Policy.rulesOf().pipe(Effect.orElseSucceed(() => null));
  if (rules === null) {
    reasons.push("the repository's branch rules could not be read");
    return { ok: false, reasons };
  }
  if (Policy.isProtected(rules, pull.base)) {
    const approved = pullApprovals(pull).length;
    if (approved < rules.requiredApprovals) {
      reasons.push(
        `needs ${String(rules.requiredApprovals)} approval${rules.requiredApprovals === 1 ? "" : "s"} of the proposed revision, has ${String(approved)}`,
      );
    }
    const reported = new Map(latestChecks(pull).map((check) => [check.name, check.status]));
    for (const name of rules.requiredChecks) {
      const status = reported.get(name);
      if (status === undefined) {
        reasons.push(`required check '${name}' has not reported on the proposed revision`);
      } else if (status !== "success") {
        reasons.push(`required check '${name}' is ${status}`);
      }
    }
    if (rules.requireResolvedThreads) {
      const unresolved = pull.threads.filter((thread) => !thread.resolved).length;
      if (unresolved > 0) {
        reasons.push(
          `${String(unresolved)} review thread${unresolved === 1 ? "" : "s"} must be resolved first`,
        );
      }
    }
  }
  return { ok: reasons.length === 0, reasons };
});

/**
 * How many commits the proposal carries beyond its base, walked from the
 * head until the base's recent history appears; both walks are capped, so
 * an ancient divergence reads as 250, never as an unbounded walk.
 */
const commitSpan = Effect.fn("Api.commitSpan")(function* (pull: ProjectedPull) {
  if (pull.head === null) return 0;
  const repository = yield* Repository;
  const baseTip = yield* repository.readRef(pull.base);
  const reachable =
    baseTip === null ? [] : yield* Stream.runCollect(repository.log(baseTip, { limit: 250 }));
  const seen = new Set(reachable.map((commit) => commit.oid));
  const walked = yield* Stream.runCollect(repository.log(pull.head, { limit: 250 })).pipe(
    // A proposal whose head the repository no longer holds — pushed away,
    // collected — has no range to count, and "0" is the honest answer the
    // detail's unavailable state renders.
    Effect.catchTag("ObjectNotFound", () => Effect.succeed([])),
  );
  let span = 0;
  for (const commit of walked) {
    if (seen.has(commit.oid)) break;
    span += 1;
  }
  return span;
});

const pullDetail = (
  pull: ProjectedPull,
  judged: { readonly mergeable: HubMergeable; readonly commits: number },
): HubPullDetail => ({
  ...pullSummary(pull, judged.mergeable),
  commits: judged.commits,
  description: pull.description,
  mergeCommit: pull.mergeCommit,
  reviews: pull.reviews.map((review) => ({
    id: review.id,
    author: review.author,
    head: review.head,
    base: review.base,
    commit: review.commit,
    decision: review.decision,
    body: review.body,
    at: review.at.toISOString(),
    dismissed: review.dismissed,
    stale: review.stale,
  })),
  threadList: pull.threads.map((thread) => ({
    id: thread.id,
    commit: thread.commit,
    path: thread.path,
    side: thread.side,
    line: thread.line,
    head: thread.head,
    resolved: thread.resolved,
    comments: thread.comments.map((comment) => ({
      id: comment.id,
      author: comment.author,
      body: comment.body,
      at: comment.at.toISOString(),
    })),
  })),
  checkList: pull.checks.map((check) => ({
    name: check.name,
    provider: check.provider,
    head: check.head,
    status: check.status,
    url: check.url,
    at: check.at.toISOString(),
    author: check.author,
  })),
  rejected: pull.rejected.map((entry) => ({ commit: entry.commit, reason: entry.reason })),
});

/**
 * The genesis and trust view a pull-request read folds against, or the reason
 * there is none. A repository without a genesis has an empty hub, not an
 * erroring one: events may even be present, but nothing can judge their
 * signers, so reporting them as state would promote unjudged claims.
 */
const hubView = Effect.fn("Api.hubView")(function* () {
  const stored = yield* readGenesis().pipe(
    Effect.mapError(
      () => new Invalid({ field: "repo", reason: "the repository's identity could not be read" }),
    ),
  );
  if (stored === null) {
    return {
      enabled: false,
      reason: "this repository has no genesis, so hub events have nothing to be judged against",
    } as const;
  }
  // Reuse the trust projection the guard already folded for this request when
  // available, avoiding redundant signature verification on every hub read.
  const requester = yield* Effect.serviceOption(Auth.Requester);
  const trust =
    Option.isSome(requester) && requester.value.projection.repoId === stored.genesis.repoId
      ? requester.value.projection
      : yield* projectTrust(stored.genesis).pipe(Effect.catchTag("StorageFailure", Effect.die));
  return { enabled: true, genesis: stored.genesis, trust } as const;
});

/**
 * The fingerprints whose signatures verify over these exact bytes — every
 * offered signature must, or the request is refused: bytes nobody signed can
 * never count, and appending them would only grow a ref every replica then
 * has to carry.
 */
const verifiedSigners = Effect.fn("Api.verifiedSigners")(function* (
  bytes: Uint8Array,
  signatures: ReadonlyArray<string>,
) {
  if (signatures.length === 0) {
    return yield* new Invalid({
      field: "signatures",
      reason:
        "an event needs at least one signature; the projection judges unsigned bytes as noise",
    });
  }
  const signers: Array<Fingerprint> = [];
  for (const armored of signatures) {
    const key = yield* verifySignature(armored, bytes, SIGNING_NAMESPACE);
    if (key === null) {
      return yield* new Invalid({
        field: "signatures",
        reason: "a signature does not verify over the payload bytes",
      });
    }
    signers.push(yield* fingerprintOf(key));
  }
  return signers;
});

/**
 * Whether any of these signers is an unexpired member holding `capability`
 * under this trust view — `null`, or the denial to report. Judged over the
 * *signers* rather than the transport principal: a relay may carry bytes
 * somebody else signed, and it is the signature that makes the statement.
 */
const signerAuthorized = Effect.fn("Api.signerAuthorized")(function* (
  trust: TrustProjection,
  signers: ReadonlyArray<Fingerprint>,
  capability: string,
) {
  let denial = `no signature comes from a member holding ${capability}`;
  for (const signer of signers) {
    const verdict = yield* authorizeKey({ projection: trust, signer, capability });
    if (verdict.ok) return null;
    denial = verdict.reason;
  }
  return denial;
});

/** base64 → bytes, the inverse of this file's `toBase64`. */
const fromBase64 = (content: string): Uint8Array | null => {
  try {
    const binary = atob(content);
    const bytes = new Uint8Array(binary.length);
    for (let index = 0; index < binary.length; index += 1) bytes[index] = binary.charCodeAt(index);
    return bytes;
  } catch {
    return null;
  }
};

/** Where a pre-signed record lands, and what it is charged. */
interface AppendTarget {
  readonly ref: string;
  readonly message: string;
  readonly valid: boolean;
  readonly field: string;
  readonly repo: string;
  readonly capability: string;
  /** Set for a trace record; a Context Exposure also decodes its payload. */
  readonly trace?: { readonly exposure: Exposure.Payload | null };
}

/**
 * A trace record, which push has always accepted and this endpoint had not.
 *
 * Two shapes share the namespace: a Context Exposure and the runtime records
 * (`telemetry/Records`). Each is tried in turn, because neither decoder reads
 * the other's — and a tombstone is charged `hub.redact` here as it is at the
 * push boundary, since a redactor is the one writer a trace ref admits from
 * outside its own capability. The payload bound is `Trace.append`'s: an
 * oversized record on a ref this version cannot rewind is one every replica
 * pays for.
 */
const traceTarget = Effect.fn("Api.traceTarget")(function* (
  bytes: Uint8Array,
): Effect.fn.Return<AppendTarget, Invalid> {
  const exposure = yield* Exposure.decode(bytes).pipe(Effect.orElseSucceed(() => null));
  const record =
    exposure !== null
      ? null
      : yield* Records.decode(bytes).pipe(
          Effect.catchTag("Invalid", () =>
            Effect.fail(
              new Invalid({
                field: "payload",
                reason: "the payload is not a pull-request, task, session or trace record",
              }),
            ),
          ),
        );
  if (bytes.length > Trace.MAX_PAYLOAD) {
    return yield* new Invalid({
      field: "payload",
      reason: `a trace record may not exceed ${Trace.MAX_PAYLOAD} bytes; this one is ${bytes.length}`,
    });
  }
  const payload = exposure ?? record;
  if (payload === null) {
    return yield* new Invalid({ field: "payload", reason: "the payload is not a trace record" });
  }
  return {
    ref: Trace.refOf(payload.session),
    message: `${payload.type} ${payload.id}\n`,
    valid: Trace.isTraceId(payload.session),
    field: "session",
    repo: payload.repo,
    capability: payload.type === Records.REDACTED ? "hub.redact" : Records.CAPABILITY,
    trace: { exposure },
  };
});

/** The largest blob a trace writer attaches: a retained render. */
const MAX_ATTACHMENT = Render.MAX_RENDER;

/** The modes `Exposure.expose` writes its `context/` entries with. */
const BLOB_MODE = "100644";
const TREE_MODE = "40000";

/**
 * The tree entries a record carries beside its payload, or why it may not.
 *
 * Held to what `Exposure.expose` writes and nothing wider: the three paths
 * under `context/`, each at most once, the view as an edge to a tree this
 * repository already holds. Anything else — a path of the caller's choosing,
 * a blob under a name the audit never reads — would be bytes on an
 * append-only ref that no reader accounts for and no retention policy names.
 * And what `expose` refuses before writing, this refuses too: a pack that
 * does not hash to `payload.pack`, a view that is not the pack's own, a
 * render that does not hash to its commitment. An exposure whose evidence
 * fails its own audit the moment it lands is not one to append.
 */
const attachmentsFor = Effect.fn("Api.attachmentsFor")(function* (
  target: AppendTarget,
  attachments: ReadonlyArray<HubEventAttachment>,
) {
  if (attachments.length === 0 && target.trace?.exposure == null) return [];
  if (target.trace?.exposure == null) {
    return yield* new Invalid({
      field: "attachments",
      reason: "only a context exposure carries attachments",
    });
  }
  const exposure = target.trace.exposure;
  const repository = yield* Repository;

  const seen = new Set<string>();
  const decoded = new Map<
    string,
    { readonly bytes: Uint8Array | null; readonly tree: Oid | null }
  >();
  for (const attachment of attachments) {
    if (seen.has(attachment.path)) {
      return yield* new Invalid({
        field: "attachments",
        reason: `'${attachment.path}' is attached more than once`,
      });
    }
    seen.add(attachment.path);
    const wantsTree = attachment.path === Exposure.VIEW;
    if (attachment.path !== Exposure.PACK && attachment.path !== Exposure.RENDER && !wantsTree) {
      return yield* new Invalid({
        field: "attachments",
        reason: `'${attachment.path}' is not a path a context exposure retains; one of ${Exposure.PACK}, ${Exposure.VIEW}, ${Exposure.RENDER}`,
      });
    }
    if ((attachment.content === undefined) === (attachment.tree === undefined)) {
      return yield* new Invalid({
        field: "attachments",
        reason: `'${attachment.path}' must carry exactly one of content or tree`,
      });
    }
    if (wantsTree !== (attachment.tree !== undefined)) {
      return yield* new Invalid({
        field: "attachments",
        reason: wantsTree
          ? `'${attachment.path}' is a tree edge; name the tree, not its bytes`
          : `'${attachment.path}' is a blob; send its bytes, not a tree`,
      });
    }
    if (attachment.content !== undefined) {
      const bytes = fromBase64(attachment.content);
      if (bytes === null) {
        return yield* new Invalid({
          field: "attachments",
          reason: `'${attachment.path}' is not valid base64`,
        });
      }
      if (bytes.length > MAX_ATTACHMENT) {
        return yield* new Invalid({
          field: "attachments",
          reason: `'${attachment.path}' may not exceed ${MAX_ATTACHMENT} bytes`,
        });
      }
      decoded.set(attachment.path, { bytes, tree: null });
    } else {
      const tree = Pack.unqualify(attachment.tree ?? "");
      if (tree === null) {
        return yield* new Invalid({
          field: "attachments",
          reason: `'${attachment.tree}' is not a qualified tree oid`,
        });
      }
      decoded.set(attachment.path, { bytes: null, tree });
    }
  }

  // The pack and the view are what an audit reads first; `expose` never
  // writes a record without them, so neither does this.
  const packBytes = decoded.get(Exposure.PACK)?.bytes;
  const view = decoded.get(Exposure.VIEW)?.tree;
  if (packBytes === undefined || packBytes === null || view === undefined || view === null) {
    return yield* new Invalid({
      field: "attachments",
      reason: `a context exposure attaches ${Exposure.PACK} and ${Exposure.VIEW}`,
    });
  }
  const packOid = yield* hashObject({ type: "blob", data: packBytes });
  if (Pack.qualify(packOid) !== exposure.pack) {
    return yield* new Invalid({
      field: "attachments",
      reason: `${Exposure.PACK} hashes to ${Pack.qualify(packOid)}, not the payload's ${exposure.pack}`,
    });
  }
  const pack = yield* Pack.decode(packBytes);
  if (pack.view.tree !== Pack.qualify(view)) {
    return yield* new Invalid({
      field: "attachments",
      reason: `${Exposure.VIEW} names ${Pack.qualify(view)}, not the pack's ${pack.view.tree}`,
    });
  }
  // A tree this repository holds, for the reason `expose` reads it: a `view`
  // entry naming an absent object is an edge git will fetch and then refuse
  // to walk, on a record that can never be deleted.
  yield* repository.readTree(view).pipe(
    Effect.catchTag("ObjectNotFound", () =>
      Effect.fail(
        new Invalid({
          field: "attachments",
          reason: `${Exposure.VIEW} names ${Pack.qualify(view)}, which is not a tree this repository holds`,
        }),
      ),
    ),
  );
  const render = decoded.get(Exposure.RENDER)?.bytes ?? null;
  if (render !== null) {
    const digest = yield* Render.sha256(render);
    if (digest !== exposure.renderDigest) {
      return yield* new Invalid({
        field: "attachments",
        reason: `${Exposure.RENDER} hashes to ${digest}, not the payload's commitment ${exposure.renderDigest}`,
      });
    }
  }

  const attached: Array<TreeEntry> = [
    { mode: BLOB_MODE, name: "pack.json", oid: yield* repository.writeBlob(packBytes) },
    { mode: TREE_MODE, name: "view", oid: view },
  ];
  if (render !== null) {
    attached.push({
      mode: BLOB_MODE,
      name: "render.bin",
      oid: yield* repository.writeBlob(render),
    });
  }
  return [
    { mode: TREE_MODE, name: Exposure.DIRECTORY, oid: yield* repository.writeTree(attached) },
  ] satisfies ReadonlyArray<TreeEntry>;
});

/**
 * A revision an anchored-note read is asked about, as an oid.
 *
 * The server is bare, so "now" is a commit rather than a checkout — which is
 * also what makes the same endpoint answer for a pull request's head. A
 * repository with nothing committed has no source to compare a baseline
 * against, and saying so is more use than reporting every note missing.
 */
const commitOf = Effect.fn("Api.commitOf")(function* (name: string, field: "base" | "head") {
  const repository = yield* Repository;
  const revision = revisionOf(name);
  const oid = isOid(revision) ? revision : yield* repository.resolve(revision);
  if (oid === null) {
    // Named by the caller: only the call site knows which query parameter the
    // value came from, and reporting `head` for a bad `base` sends a client
    // to fix the one that was already right.
    return yield* new Invalid({ field, reason: `unknown revision '${name}'` });
  }
  return oid;
});

/** One projected note on the wire; a conflict travels as a non-empty list. */
const noteView = (note: HubNotes.Projection) => ({
  id: note.id,
  path: note.path,
  anchor: note.anchor,
  text: note.text,
  createdAt: note.createdAt,
  createdBy: note.createdBy,
  updatedAt: note.updatedAt,
  updatedBy: note.updatedBy,
  active: note.active,
  pinned: note.pinned,
  baseline: note.baseline,
  competing: note.state === "conflicted" ? note.competing : [],
});

export const hubHandlers = HttpApiBuilder.group(api, "hub", (group) =>
  group
    .handle("tasks", ({ query }) =>
      Effect.gen(function* () {
        const ids = yield* HubTask.tasks();
        const paged = page(ids, query);
        if (paged.items.length === 0) return { ...paged, items: [] };
        // Children and cycles can cross page boundaries. Read every edge, but
        // retain full projections only for this page; other task descriptions
        // and event histories need not accumulate in the response's memory.
        const above = new Map<string, string | null>(ids.map((id) => [id, null]));
        const wanted = new Set(paged.items);
        const states = new Map<string, Effect.Success<ReturnType<typeof HubTask.project>>>();
        yield* Effect.forEach(
          ids,
          (id) =>
            Effect.gen(function* () {
              const state = yield* HubTask.project(id);
              above.set(id, state.parent);
              if (wanted.has(id)) states.set(id, state);
            }),
          { concurrency: 4, discard: true },
        );
        const { parents, children } = hierarchy(above);
        return {
          ...paged,
          items: paged.items.flatMap((id) => {
            const state = states.get(id);
            if (state === undefined) return [];
            return [
              {
                task: state.task,
                exists: state.exists,
                title: state.title,
                description: state.description,
                refs: state.refs,
                parent: parents.get(state.task) ?? null,
                children: children.get(state.task) ?? [],
                available: state.available,
                claim: state.claim,
                closed: state.closed,
                sessions: state.sessions,
              },
            ];
          }),
        };
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("pulls", ({ query }) =>
      Effect.gen(function* () {
        const view = yield* hubView();
        if (!view.enabled) {
          return {
            enabled: false,
            reason: view.reason,
            items: [],
            next_cursor: null,
            has_more: false,
          };
        }

        const repository = yield* Repository;
        const ids: Array<string> = [];
        for (const [name] of yield* repository.refs) {
          const id = HubEvent.prOf(name);
          if (id !== null) ids.push(id);
        }
        const paged = page(ids.sort(), query);
        const pulls = yield* Effect.forEach(
          paged.items,
          (id) =>
            projectPull(view.genesis, view.trust, id).pipe(
              Effect.flatMap((pull) =>
                mergeability(pull).pipe(Effect.map((mergeable) => pullSummary(pull, mergeable))),
              ),
            ),
          { concurrency: 4 },
        );
        return { enabled: true, reason: null, ...paged, items: pulls };
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("pull", ({ params }) =>
      Effect.gen(function* () {
        const view = yield* hubView();
        if (!view.enabled) {
          return yield* new Invalid({ field: "pr", reason: view.reason });
        }
        const repository = yield* Repository;
        if (
          !HubEvent.isPullRequestId(params.id) ||
          (yield* repository.readRef(HubEvent.refOf(params.id))) === null
        ) {
          return yield* new Invalid({
            field: "pr",
            reason: `this repository holds no pull request '${params.id}'`,
          });
        }
        const pull = yield* projectPull(view.genesis, view.trust, params.id);
        return pullDetail(pull, {
          mergeable: yield* mergeability(pull),
          commits: yield* commitSpan(pull),
        });
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("sessions", ({ query }) =>
      Effect.gen(function* () {
        const ids = yield* HubSession.sessions();
        const paged = page(ids, query);
        const states = yield* Effect.forEach(paged.items, (id) => HubSession.project(id), {
          concurrency: 4,
        });
        const items: Array<HubSessionSummary> = states.map((state) => ({
          session: state.session,
          agent: state.agent,
          refs: state.refs,
          pulls: state.pulls,
          commits: state.commits.length,
          decisions: {
            total: state.decisions.length,
            open: state.decisions.filter((decision) => decision.chose === null).length,
          },
          usage: state.usage,
        }));
        return { ...paged, items };
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("session", ({ params }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        if (
          !HubSession.isSessionId(params.id) ||
          (yield* repository.readRef(HubSession.refOf(params.id))) === null
        ) {
          return yield* new Invalid({
            field: "session",
            reason: `this repository holds no session '${params.id}'`,
          });
        }
        const state = yield* HubSession.project(params.id);
        return {
          session: state.session,
          exists: state.exists,
          agent: state.agent,
          instructions: state.instructions,
          prompts: state.prompts,
          commits: state.commits,
          refs: state.refs,
          pulls: state.pulls,
          notes: state.notes,
          decisions: state.decisions,
          redacted: state.redacted,
          usage: state.usage,
        };
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("members", () =>
      Effect.gen(function* () {
        const view = yield* hubView();
        if (!view.enabled) return { enabled: false, reason: view.reason, members: [] };
        return {
          enabled: true,
          reason: null,
          members: [...view.trust.members.values()].map((member) => ({
            fingerprint: member.fingerprint,
            publicKey: member.publicKey,
            capabilities: member.capabilities,
            grantedAt: member.grantedAt.toISOString(),
            expiresAt: member.expiresAt === null ? null : member.expiresAt.toISOString(),
          })),
        };
      }),
    )
    .handle("notes", ({ query }) =>
      Effect.gen(function* () {
        // Selected through the index, which folds only the notes a path
        // query could be about and falls back to the full walk when the refs
        // have moved under it. Paged after that rather than before: unlike the
        // task listing, a path filter has to know each note's path to answer.
        const selected = yield* NoteIndex.select(query.path);
        return page(selected.map(noteView), query);
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("note", ({ params }) =>
      Effect.gen(function* () {
        const repository = yield* Repository;
        if (
          !HubNote.isNoteId(params.id) ||
          (yield* repository.readRef(HubNote.refOf(params.id))) === null
        ) {
          return yield* new Invalid({
            field: "note",
            reason: `this repository has no note '${params.id}'`,
          });
        }
        const projected = yield* HubNotes.project(params.id);
        if (projected === null) {
          return yield* new Invalid({
            field: "note",
            reason: `${params.id} has no signed creation and projects to nothing`,
          });
        }
        const walked = yield* HubNote.entries(params.id);
        return {
          note: noteView(projected),
          events: walked.events.map((entry) => ({
            commit: entry.commit,
            id: entry.payload.id,
            type: entry.payload.type,
            issuedAt: entry.payload.issuedAt,
          })),
          unreadable: walked.unreadable,
        };
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("noteCheck", ({ query }) =>
      Effect.gen(function* () {
        const head = yield* commitOf(query.head ?? "HEAD", "head");
        const source = yield* NoteAudit.revision(head);
        // Range auditing follows renames before filtering the resolved paths.
        // Select all notes so old anchors can move into the requested scope.
        // Single-revision selection uses current paths to keep moved anchors.
        const notes = yield* query.base === undefined
          ? NoteIndex.select(query.path, yield* NoteAudit.present(source, query.path))
          : NoteIndex.select();
        const audited =
          query.base === undefined
            ? yield* NoteAudit.auditAll(notes, source, query.path)
            : yield* NoteAudit.auditRange(
                notes,
                yield* commitOf(query.base, "base"),
                head,
                query.path,
              );
        return {
          query: query.path ?? null,
          base: query.base ?? null,
          head,
          notes: audited,
          actionable: audited.some((entry) => NoteAudit.actionable(entry.status)),
        };
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("why", ({ query }) =>
      Effect.gen(function* () {
        const head = yield* commitOf(query.head ?? "HEAD", "head");
        const source = yield* NoteAudit.revision(head);
        const notes = yield* NoteAudit.auditAll(
          yield* NoteIndex.select(query.path, yield* NoteAudit.present(source, query.path)),
          source,
          query.path,
        );
        // §4 keeps the two halves separate storage concepts and lets one read
        // return both: the anchored constraints for this path, and what the
        // repository generally holds.
        const membership = yield* hubView();
        const memory = yield* HubMemory.derive({
          view: yield* Pack.committed(head),
          repo: membership.enabled ? membership.genesis.repoId : null,
          trust: membership.enabled ? membership.trust : null,
        });
        return { query: query.path, head, notes, memory: memory.entries };
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("append", ({ payload }) =>
      Effect.gen(function* () {
        const bytes = fromBase64(payload.payload);
        if (bytes === null) {
          return yield* new Invalid({ field: "payload", reason: "payload is not valid base64" });
        }
        const signers = yield* verifiedSigners(bytes, payload.signatures);

        // The payload's own shape names its ref: a pull-request event carries
        // `pr`, a task event `task`. Decoded from the exact signed bytes, so
        // what is appended is what was signed — and the decoded family also
        // names the repository the event was minted for and the capability
        // its signer is charged, which the checks below hold it to.
        const target = yield* HubEvent.decode(bytes).pipe(
          Effect.map((event) => ({
            ref: HubEvent.refOf(event.pr),
            message: `${event.type} ${event.id}\n`,
            valid: HubEvent.isPullRequestId(event.pr),
            field: "pr",
            repo: event.repo,
            capability: HubEvent.capabilityFor(event),
          })),
          Effect.catchTag("Invalid", () =>
            HubTask.decode(bytes).pipe(
              Effect.map((event) => ({
                ref: HubTask.refOf(event.task),
                message: `${event.type} ${event.id}\n`,
                valid: HubTask.isTaskId(event.task),
                field: "task",
                repo: event.repo,
                capability: event.type === "event.redacted" ? "hub.redact" : "hub.task",
              })),
              Effect.catchTag("Invalid", () =>
                HubSession.decode(bytes).pipe(
                  Effect.map((event) => ({
                    ref: HubSession.refOf(event.session),
                    message: `${event.type} ${event.id}\n`,
                    valid: HubSession.isSessionId(event.session),
                    field: "session",
                    repo: event.repo,
                    capability: event.type === "event.redacted" ? "hub.redact" : "hub.session",
                  })),
                  Effect.catchTag("Invalid", () =>
                    HubNote.decode(bytes).pipe(
                      Effect.map((event) => ({
                        ref: HubNote.refOf(event.note),
                        message: `${event.type} ${event.id}\n`,
                        valid: HubNote.isNoteId(event.note),
                        field: "note",
                        repo: event.repo,
                        capability: event.type === "event.redacted" ? "hub.redact" : "hub.note",
                      })),
                      Effect.catchTag("Invalid", () => traceTarget(bytes)),
                    ),
                  ),
                ),
              ),
            ),
          ),
        );
        if (!target.valid) {
          return yield* new Invalid({
            field: target.field,
            reason: "the event names an id that cannot name a ref",
          });
        }
        // With a genesis, who signed decides. Check authority and write access
        // BEFORE writing any attachment or record objects to the store.
        const view = yield* hubView();
        if (view.enabled) {
          if (target.repo !== view.trust.repoId) {
            return yield* new Invalid({
              field: "repo",
              reason: `the event was minted for repository '${target.repo}', not this one`,
            });
          }
          const denial = yield* signerAuthorized(view.trust, signers, target.capability);
          if (denial !== null) {
            return yield* new Invalid({ field: "signatures", reason: denial });
          }
        } else {
          const open = yield* Effect.serviceOption(Auth.AnonymousWrites);
          if (!Option.getOrElse(open, () => false)) {
            return yield* new Invalid({
              field: "repo",
              reason:
                "this repository has no membership to authorize a write; run `hub init` to give it one",
            });
          }
        }

        // Write attachments only after authorization succeeded.
        const attach = yield* attachmentsFor(target, payload.attachments ?? []);

        // The same judge a push of this ref meets, on the same shape: write
        // the record commit (an object write — nothing reachable changes),
        // ask `Policy.gate` about the ref update it implies, and apply under
        // the compare-and-swap the verdict was reached on. `gateWrite` is the
        // wrong door here on purpose — it refuses the append-only namespaces
        // wholesale because the JSON verbs move refs arbitrarily, and this
        // endpoint is the hub's own append, which is what the push-side gate
        // knows how to judge (containment, ceilings, population, capability).
        const commit = yield* Effect.gen(function* () {
          const repository = yield* Repository;
          const head = yield* repository.readRef(target.ref);
          const record = yield* writeRecord({
            name: HubEvent.RECORD,
            payload: bytes,
            signatures: payload.signatures,
            parents: head === null ? [] : [head],
            message: target.message,
            attach,
          });
          const verdict = yield* Policy.gate(
            [{ name: target.ref, value: record, expected: head }],
            false,
            // No envelope claim is made about a JSON append; see `gate`.
            false,
          );
          const refusal = verdict.refused[0];
          if (refusal !== undefined) {
            return yield* new Invalid({ field: "ref", reason: refusal.reason });
          }
          const allowed = verdict.updates[0];
          if (allowed === undefined || allowed.value === null) {
            return yield* new Invalid({ field: "ref", reason: "the gate allowed nothing" });
          }
          yield* repository.setRef({
            name: target.ref,
            to: allowed.value,
            expected: allowed.expected,
          });
          return record;
        }).pipe(
          // The same retry discipline `Event.appendTo` applies: a lost race
          // re-reads the head and re-judges, because adding an event does not
          // change what it says.
          Effect.retry({
            times: 3,
            while: (error) => error._tag === "RefConflict",
          }),
        );
        return { ref: target.ref, commit };
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    )
    .handle("merge", ({ params, payload }) =>
      Effect.gen(function* () {
        const view = yield* hubView();
        if (!view.enabled) {
          return yield* new Invalid({ field: "pr", reason: view.reason });
        }
        const repository = yield* Repository;
        const ref = HubEvent.refOf(params.id);
        if (!HubEvent.isPullRequestId(params.id) || (yield* repository.readRef(ref)) === null) {
          return yield* new Invalid({
            field: "pr",
            reason: `this repository holds no pull request '${params.id}'`,
          });
        }

        const bytes = fromBase64(payload.payload);
        if (bytes === null) {
          return yield* new Invalid({ field: "payload", reason: "payload is not valid base64" });
        }
        const signers = yield* verifiedSigners(bytes, payload.signatures);

        const event = yield* HubEvent.decode(bytes).pipe(
          Effect.catchTag("Invalid", () =>
            Effect.fail(
              new Invalid({ field: "payload", reason: "the payload is not a pull-request event" }),
            ),
          ),
        );
        const qualified = HubEvent.qualify(payload.head);
        if (event.type !== "pr.merged" || event.pr !== params.id) {
          return yield* new Invalid({
            field: "payload",
            reason: "the signed record must be pr.merged for this pull request",
          });
        }
        if (event.repo !== view.trust.repoId) {
          return yield* new Invalid({
            field: "repo",
            reason: `the event was minted for repository '${event.repo}', not this one`,
          });
        }
        // The base advances by fast-forward to the reviewed revision and to
        // nothing else: a merge commit nobody reviewed does not enter a
        // branch by this route, so the record must say exactly that.
        if (event.head !== qualified || event.mergeCommit !== qualified) {
          return yield* new Invalid({
            field: "payload",
            reason: "the signed record must name the approved head as both head and merge commit",
          });
        }
        const denial = yield* signerAuthorized(view.trust, signers, HubEvent.capabilityFor(event));
        if (denial !== null) {
          return yield* new Invalid({ field: "signatures", reason: denial });
        }

        // Everything below re-reads, judges and applies as one attempt, and
        // a lost race re-runs the whole of it: the projection, the target's
        // compare-and-swap and the record's parent are all re-derived, so a
        // retry cannot apply a stale verdict.
        return yield* Effect.gen(function* () {
          const pull = yield* projectPull(view.genesis, view.trust, params.id);
          const baseNow = yield* repository.readRef(pull.base);

          // Idempotent for the transition that already committed: asking for
          // a merge the repository already shows is agreement, not an error.
          if (pull.state === "merged") {
            if (pull.mergeCommit === payload.head && baseNow === payload.head) {
              const held = yield* repository.readRef(ref);
              if (held === null) {
                return yield* new Invalid({ field: "pr", reason: "the pull request vanished" });
              }
              return { pr: params.id, base: pull.base, commit: payload.head, event: held };
            }
            return yield* new Invalid({
              field: "pr",
              reason: `${params.id} is already merged`,
            });
          }
          if (pull.state !== "open") {
            return yield* new Invalid({
              field: "pr",
              reason: `${params.id} is ${pull.state}, not open`,
            });
          }
          if (pull.head !== payload.head) {
            return yield* new Invalid({
              field: "head",
              reason: "the proposed revision has changed since this merge was decided",
            });
          }

          // The target either still stands where the caller decided, or —
          // the retry after an interrupted attempt — already stands at the
          // approved head, in which case only the record is missing.
          const advanced = baseNow === payload.head;
          if (!advanced && baseNow !== payload.expected) {
            return yield* new RefConflict({
              ref: pull.base,
              expected: payload.expected,
              actual: baseNow,
            });
          }
          if (!advanced && baseNow !== null) {
            const forward = yield* repository.isAncestor(baseNow, payload.head);
            if (!forward) {
              return yield* new Invalid({
                field: "head",
                reason: `${pull.base} holds commits the approved head does not contain; update the pull request first`,
              });
            }
          }

          const prHead = yield* repository.readRef(ref);
          const record = yield* writeRecord({
            name: HubEvent.RECORD,
            payload: bytes,
            signatures: payload.signatures,
            parents: prHead === null ? [] : [prHead],
            message: `${event.type} ${event.id}\n`,
          });

          // Both moves judged as one atomic batch, exactly as a push carrying
          // the branch and its event together is: branch protection counts
          // the approvals and checks, the append-only rules judge the record,
          // and neither ref moves unless both may.
          const updates: Array<RefUpdate> = [
            ...(advanced ? [] : [{ name: pull.base, value: payload.head, expected: baseNow }]),
            { name: ref, value: record, expected: prHead },
          ];
          const verdict = yield* Policy.gate(updates, true, false);
          const refusal = verdict.refused[0];
          if (refusal !== undefined) {
            return yield* new Invalid({ field: "ref", reason: refusal.reason });
          }
          if (verdict.updates.length !== updates.length) {
            return yield* new Invalid({ field: "ref", reason: "the gate allowed nothing" });
          }

          // The branch moves first, the record lands second. The projection
          // counts a `pr.merged` the moment it names a proposed revision —
          // it never consults the base ref — so record-first would show a
          // merged pull request over a branch that had not moved, which is
          // the lie this endpoint exists to end. Branch-first, the one
          // reachable interruption is a base already at the approved head
          // with the record still missing: the pull request stays honestly
          // open, and a retry of this same request skips the move (see
          // `advanced`) and lands only the record.
          if (!advanced) {
            yield* repository.setRef({ name: pull.base, to: payload.head, expected: baseNow });
          }
          yield* repository.setRef({ name: ref, to: record, expected: prHead });
          return { pr: params.id, base: pull.base, commit: payload.head, event: record };
        }).pipe(
          Effect.retry({
            times: 3,
            while: (error) => error._tag === "RefConflict",
          }),
        );
      }).pipe(Effect.catchTag("StorageFailure", Effect.die)),
    ),
);

/**
 * The API as one layer: routes registered, handlers wired, response plumbing
 * (etag, platform) satisfied from core with no filesystem underneath — a
 * Worker has none, and nothing here serves files.
 *
 * The registry parameter has no default, deliberately. An earlier version
 * defaulted it to `Remotes.none`, and one host was still on the default —
 * serving `/remotes` as permanently empty with nothing in the types to say
 * so. A host without persistence says `Remotes.none` where it builds the
 * layer, so the choice is visible exactly where it is made.
 *
 * The anchor resolver is a parameter for the same reason and one more:
 * `toWebHandler` erases a handler's remaining requirements to `unknown`, so a
 * resolver merged in somewhere central and later dropped would not fail to
 * compile — it would answer `git+ why` with "Service not found" at runtime, on
 * the read an agent makes before every edit. Named here, a host that has no
 * parser says so in one word (`Anchor.file`, §30's whole-file minimum) and a
 * host that cannot load one names `Anchor.file` instead.
 *
 * Every host currently passes the same `Anchor.syntax` layer, and that is the
 * point rather than a redundancy: a host quietly deploying a *different*
 * resolver from the one the CLI signs baselines with makes every note read
 * `rebaseline-required` — which §24 leaves advisory, so the merge check goes
 * green with the real drift hidden behind it. Naming the resolver at each host
 * is what makes such a divergence a visible edit rather than a default.
 */
export const layer = (registry: Layer.Layer<Remotes>, resolver: Layer.Layer<AnchorResolver>) =>
  HttpApiBuilder.layer(api).pipe(
    Layer.provide(handlers),
    Layer.provide(remoteHandlers),
    Layer.provide(hubHandlers),
    Layer.provide(HttpPlatform.layer),
    Layer.provide(Etag.layerWeak),
    Layer.provide(FileSystem.layerNoop({})),
    Layer.provide(Path.layer),
    // Merged rather than provided: a handler's own requirements are
    // request-scoped, and `HttpRouter.toWebHandler` resolves them from what
    // the app layer *outputs* — which is why every host merges `Repository`
    // in the same way.
    Layer.provideMerge(registry),
    Layer.provideMerge(resolver),
  );
