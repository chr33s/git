/**
 * `git-upload-pack` over smart HTTP — the half of a git server that answers a
 * clone or a fetch — as a library.
 *
 * Web `Request` in, web `Response` out, `Repository` the only requirement:
 *
 *   GET  …/info/refs?service=git-upload-pack   advertisement
 *   POST …/git-upload-pack                     wants/haves -> ACKs and a pack
 *
 * Protocol v0 (stateless-rpc) and v2 (`ls-refs`, `fetch`), shallow included.
 * Authentication, routing to a repository and response delivery are the
 * caller's; `handle` only looks at the last path segments.
 *
 * The request body is the one thing here written by whoever is asking, so it
 * is read in two steps that do not share state: `read` turns bytes into a
 * `Command` — plain data, every field validated, every refusal a typed error
 * — and `respond` answers a `Command` without ever seeing the body. A host
 * that would rather not parse where it serves can run them apart.
 *
 * `read` is strict on purpose. git itself dies on a line it does not expect,
 * and a lenient reader is how a malformed `want` becomes a different request
 * than the one that was sent. What bounds it is `Limits`: bytes after
 * decompression, pkt-lines, and graph steps for the walk that follows.
 *
 * Negotiation speaks `multi_ack_detailed`: every common `have` is tagged
 * `ACK <oid> common`, and `ACK <oid> ready` goes out once
 * `Repository.canServe` proves a pack cut at the common set is complete.
 * Deliberately not advertised: `thin-pack` (the writer emits full objects)
 * and plain `multi_ack`, which `_detailed` supersedes.
 */
import { Effect, Schema, Stream } from "effect";

import {
  type GitError,
  Invalid,
  PackCorrupt,
  RequestLimitExceeded,
  type StorageFailure,
} from "../git/Error.ts";
import { concatBytes as concat } from "../git/Format.ts";
import { bandChunks, DELIM, FLUSH, pkt, PktReader } from "../git/Pkt.ts";
import * as Refspec from "../git/Refspec.ts";
import { Repository } from "../git/Repository.ts";
import { isOid, type Oid } from "../git/Store.ts";
import * as TraversalBudget from "../git/TraversalBudget.ts";
import * as RequestBody from "./RequestBody.ts";

const decoder = new TextDecoder();

const ZERO_OID = "0".repeat(40);

/** The `agent` capability every advertisement carries. */
export const AGENT = "agent=chr33s-git/0";

/** What one request may cost before it is refused with `RequestLimitExceeded`. */
export interface Limits {
  /** Request body bytes, counted after `Content-Encoding: gzip` is undone. */
  readonly negotiationBytes: number;
  /** pkt-lines in the request, separators included. */
  readonly negotiationLines: number;
  /** Object-graph steps the fetch plan may take, retries included. */
  readonly fetchGraphSteps: number;
}

export const defaultLimits: Limits = {
  negotiationBytes: 2 * 1024 * 1024,
  negotiationLines: 20_000,
  fetchGraphSteps: 250_000,
};

export interface Options {
  /** Defaults to `defaultLimits`; there is no way to ask for no limit. */
  readonly limits?: Limits;
  /**
   * Which refs exist for whoever is asking. A ref this refuses is left out of
   * both advertisements and, under `wants: "tips"`, cannot be fetched by oid.
   * `HEAD` is asked about by that name when it is detached.
   */
  readonly visible?: (ref: string) => boolean;
  /**
   * Which objects a `want` may name.
   *
   * `"any"` serves every object the store holds to anyone who knows its oid —
   * unreachable ones included, until a `gc` removes them. `"tips"` is git's
   * own default: a want must be the current value of a visible ref, and
   * anything else is refused as `not our ref`. The cost of `"tips"` is the
   * stateless race git accepts too — a ref that moves between a client's
   * advertisement and its fetch fails that fetch, and the client retries.
   */
  readonly wants?: "any" | "tips";
  /**
   * Objects a tree may name that this repository deliberately no longer
   * holds. Asked only when a plan would otherwise fail on a missing object,
   * or up front for a deepening fetch; see `plan`.
   */
  readonly absent?: Effect.Effect<ReadonlySet<Oid>, GitError, Repository>;
}

/** A clone or fetch round: what is wanted, what the client already has. */
export interface Fetch {
  readonly _tag: "Fetch";
  readonly version: 0 | 2;
  readonly wants: ReadonlyArray<Oid>;
  readonly haves: ReadonlyArray<Oid>;
  readonly clientShallow: ReadonlyArray<Oid>;
  readonly notRefs: ReadonlyArray<string>;
  readonly depth: number | undefined;
  readonly since: Date | undefined;
  readonly done: boolean;
  /** v0 only: v2's packfile section is always multiplexed. */
  readonly sideband: boolean;
  /** v0 only: v2 acknowledges every common have. */
  readonly multiAck: boolean;
}

/** v2 `ls-refs`: the refs a client asks for, rather than every ref there is. */
export interface LsRefs {
  readonly _tag: "LsRefs";
  readonly prefixes: ReadonlyArray<string>;
  readonly peel: boolean;
  readonly symrefs: boolean;
  readonly unborn: boolean;
}

/** The flush-only body git sends to probe HTTP authentication. */
export interface Probe {
  readonly _tag: "Probe";
}

export type Command = Fetch | LsRefs | Probe;

/** A bare flush or closed stream where a v2 command would start: the client is done. */
export interface End {
  readonly _tag: "End";
}

/**
 * `"request"`: smart HTTP, one command per body; a flush-only body is the auth
 * probe. `"stream"`: a duplex channel (git over SSH), commands back to back; a
 * bare flush ends the session.
 */
export type Framing = "request" | "stream";

const RESULT = "application/x-git-upload-pack-result";

/** The headers every smart-HTTP answer carries, for the given content type. */
export const headers = (type: string) => ({
  "cache-control": "no-cache",
  "content-type": type,
});

/** `Git-Protocol: version=2` is how a client opts in to v2; anything else is v0. */
export const versionOf = (request: Request): 0 | 2 =>
  (request.headers.get("git-protocol") ?? "")
    .split(":")
    .some((value) => value.trim() === "version=2")
    ? 2
    : 0;

// ---------------------------------------------------------------------------
// Reading a request
// ---------------------------------------------------------------------------

/** A text pkt-line, the conventional trailing newline stripped. */
const text = (payload: Uint8Array): string => {
  const decoded = decoder.decode(payload);
  return decoded.endsWith("\n") ? decoded.slice(0, -1) : decoded;
};

/** Control characters: nothing a ref name or a readable error may hold. */
const CONTROL = /[\p{Cc}]/gu;

/**
 * What the client wrote, short enough to put in an error. A pkt-line may be
 * 64 KiB, and a refusal that quoted all of it would hand a log, or whatever
 * renders the error, as much text as the client cared to send.
 */
const quote = (line: string): string => {
  const clipped = line.length > 80 ? `${line.slice(0, 80)}…` : line;
  // Unprintable bytes are named rather than repeated into a terminal.
  return `'${clipped.replace(CONTROL, "?")}'`;
};

const invalid = (field: string, reason: string) => new Invalid({ field, reason });

/** JavaScript's `Date` range, in seconds: ±100 million days from the epoch. */
const MAX_SECONDS = 8_640_000_000_000;

const decimal = (field: string, value: string): number => {
  // Digits only: `parseInt` would read `12abc` as 12 and `1e9` as 1.
  if (!/^[0-9]{1,15}$/.test(value)) throw invalid(field, `bad number ${quote(value)}`);
  return Number.parseInt(value, 10);
};

const oidOf = (field: string, value: string): Oid => {
  // The whole argument, not its first forty characters: `want <oid>junk` is
  // not a request for `<oid>`.
  if (!isOid(value)) throw invalid(field, `bad object id ${quote(value)}`);
  return value;
};

interface Draft {
  readonly wants: Oid[];
  readonly haves: Oid[];
  readonly clientShallow: Oid[];
  readonly notRefs: string[];
  depth: number | undefined;
  since: Date | undefined;
  done: boolean;
}

const draft = (): Draft => ({
  wants: [],
  haves: [],
  clientShallow: [],
  notRefs: [],
  depth: undefined,
  since: undefined,
  done: false,
});

/**
 * One negotiation line into the draft — the grammar v0 and v2 share. `false`
 * means the keyword is not one of theirs, and the dialect decides what an
 * unknown line is worth; a known keyword with a malformed argument throws.
 */
const argument = (into: Draft, line: string): boolean => {
  const space = line.indexOf(" ");
  const keyword = space === -1 ? line : line.slice(0, space);
  const value = space === -1 ? "" : line.slice(space + 1);

  switch (keyword) {
    case "want":
      into.wants.push(oidOf("want", value));
      return true;
    case "have":
      into.haves.push(oidOf("have", value));
      return true;
    case "shallow":
      into.clientShallow.push(oidOf("shallow", value));
      return true;
    case "deepen": {
      const depth = decimal("deepen", value);
      // `deepen 0` is git's way of saying "no depth limit".
      if (depth > 0) into.depth = depth;
      return true;
    }
    case "deepen-since": {
      const seconds = decimal("deepen-since", value);
      // Past this a `Date` is invalid, and every comparison against it false.
      if (seconds > MAX_SECONDS) throw invalid("deepen-since", `bad timestamp ${quote(value)}`);
      into.since = new Date(seconds * 1000);
      return true;
    }
    case "deepen-not": {
      // The name is resolved, never joined onto anything here; the ref store
      // confines what it will look up. This only refuses what no ref can be.
      if (value === "" || value.search(CONTROL) !== -1) {
        throw invalid("deepen-not", `bad ref ${quote(value)}`);
      }
      into.notRefs.push(value);
      return true;
    }
    case "done":
      if (space !== -1) return false;
      into.done = true;
      return true;
    default:
      return false;
  }
};

const over = (limit: number) => new RequestLimitExceeded({ budget: "negotiation lines", limit });

const readV0 = async (reader: PktReader, limit: number): Promise<Command> => {
  const into = draft();
  let sideband = false;
  let multiAck = false;
  let first = true;
  let lines = 0;
  let initialFlush = false;

  while (!into.done) {
    const item = await reader.next();
    if (item === "eof") break;
    if (++lines > limit) throw over(limit);
    if (lines === 1 && item === "flush") initialFlush = true;
    // v2's separators cannot appear in a v0 body, and treating them as
    // nothing keeps the reader total rather than throwing on a byte
    // sequence this branch simply does not expect.
    if (item === "flush" || item === "delim" || item === "end") continue;
    let line = text(item);

    // Capabilities ride on the first `want`, space-separated after the
    // oid — unlike receive-pack, which puts them after a NUL. Reading
    // this wrong is silent: the client negotiates side-band and the
    // server answers with a raw pack.
    if (first && line.startsWith("want ")) {
      const capabilities = line.slice(45).trim();
      if (capabilities !== "") {
        const requested = capabilities.split(" ");
        sideband = requested.includes("side-band-64k");
        multiAck = requested.includes("multi_ack_detailed");
        line = line.slice(0, 45).trimEnd();
      }
      first = false;
    }

    if (!argument(into, line)) throw invalid("upload-pack", `unexpected line ${quote(line)}`);
  }

  if (into.wants.length === 0) {
    if (initialFlush && lines === 1) return { _tag: "Probe" };
    throw invalid("upload-pack", "no 'want' lines");
  }
  return { _tag: "Fetch", version: 0, ...into, sideband, multiAck };
};

/**
 * v2 `fetch` arguments a stock client sends that change nothing here: the
 * writer emits full objects whether or not deltas were offered, and sends no
 * progress. Everything else that is not negotiation is a feature this server
 * never advertised, and git refuses those too.
 */
const FETCH_NOOPS = new Set(["thin-pack", "no-progress", "include-tag", "ofs-delta"]);

const fetchOf = (args: ReadonlyArray<string>): Fetch => {
  const into = draft();
  for (const line of args) {
    if (argument(into, line) || FETCH_NOOPS.has(line)) continue;
    // `git fetch --deepen`. v2 has no way to advertise `shallow` without it,
    // so it arrives; v0 never offers the capability and git refuses to ask.
    // Reading it as the absolute `deepen` beside it would answer a successful
    // fetch that deepened nothing, so it is refused here in as many words.
    if (line === "deepen-relative") throw invalid("deepen-relative", "not supported");
    throw invalid("fetch", `unexpected line ${quote(line)}`);
  }
  if (into.wants.length === 0) throw invalid("fetch", "no 'want' lines");
  return { _tag: "Fetch", version: 2, ...into, sideband: true, multiAck: true };
};

const lsRefsOf = (args: ReadonlyArray<string>): LsRefs => {
  const prefixes: string[] = [];
  let peel = false;
  let symrefs = false;
  let unborn = false;
  for (const line of args) {
    if (line.startsWith("ref-prefix ")) prefixes.push(line.slice(11));
    else if (line === "peel") peel = true;
    else if (line === "symrefs") symrefs = true;
    else if (line === "unborn") unborn = true;
    else throw invalid("ls-refs", `unexpected line ${quote(line)}`);
  }
  return { _tag: "LsRefs", prefixes, peel, symrefs, unborn };
};

/** A v2 request: a command, then capabilities, then `0001`, then arguments. */
async function readV2(reader: PktReader, limit: number, framing: "request"): Promise<Command>;
async function readV2(reader: PktReader, limit: number, framing: Framing): Promise<Command | End>;
async function readV2(reader: PktReader, limit: number, framing: Framing): Promise<Command | End> {
  let command = "";
  const args: string[] = [];
  let afterDelim = false;
  let lines = 0;

  for (;;) {
    const item = await reader.next();
    if (framing === "stream" && lines === 0 && (item === "flush" || item === "eof")) {
      // Not drained: the rest of the stream belongs to the session.
      return { _tag: "End" };
    }
    if (item === "flush" && lines === 0) {
      // Git probes HTTP authentication before a chunked RPC. Only the
      // exact flush-only body is an empty successful exchange.
      for await (const chunk of reader.rest()) {
        if (chunk.byteLength > 0) throw invalid("command", "trailing authentication probe bytes");
      }
      return { _tag: "Probe" };
    }
    if (item === "eof" || item === "flush") break;
    if (++lines > limit) throw over(limit);
    if (item === "delim") {
      afterDelim = true;
      continue;
    }
    if (item === "end") break;

    const line = text(item);
    if (afterDelim) args.push(line);
    else if (line.startsWith("command=")) command = line.slice(8);
    else if (line.startsWith("object-format=") && line !== "object-format=sha1") {
      throw invalid("object-format", `unsupported ${quote(line)}`);
    }
  }

  if (command === "ls-refs") return lsRefsOf(args);
  if (command === "fetch") return fetchOf(args);
  throw invalid("command", `unknown v2 command ${quote(command)}`);
}

/**
 * A request body as a `Command`, or why it is not one.
 *
 * Total over its input: a truncated or misframed pkt-line is `PackCorrupt`, a
 * line the grammar does not have is `Invalid`, and more lines than
 * `negotiationLines` is `RequestLimitExceeded` — nothing else escapes. The
 * byte ceiling belongs to whoever opened `input`; `serve` applies
 * `negotiationBytes` there.
 */
export const read = Effect.fn("UploadPack.read")(function* (
  input: AsyncIterable<Uint8Array>,
  version: 0 | 2,
  limits: Pick<Limits, "negotiationLines"> = defaultLimits,
) {
  const reader = new PktReader(input);
  return yield* reading(() =>
    version === 2
      ? readV2(reader, limits.negotiationLines, "request")
      : readV0(reader, limits.negotiationLines),
  );
});

/**
 * One request from a reader the caller keeps across requests: a `PktReader`
 * holds read-ahead, so a reader per request would drop the next one's start.
 *
 * `"stream"` reads v2 only. Stateful v0 sends later rounds as haves without
 * wants, which the stateless-rpc reader cannot parse.
 */
export const readFrom = Effect.fn("UploadPack.readFrom")(function* (
  reader: PktReader,
  version: 0 | 2,
  framing: Framing,
  limits: Pick<Limits, "negotiationLines"> = defaultLimits,
) {
  if (version === 0 && framing === "stream") {
    return yield* invalid("protocol", "v0 negotiation over a stream is not supported; use v2");
  }
  return yield* reading(() =>
    version === 2
      ? readV2(reader, limits.negotiationLines, framing)
      : readV0(reader, limits.negotiationLines),
  );
});

/** Run a reader, every failure typed as `read` documents. */
const reading = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({
    try: run,
    catch: (cause) =>
      Schema.is(PackCorrupt)(cause) ||
      Schema.is(Invalid)(cause) ||
      Schema.is(RequestLimitExceeded)(cause)
        ? cause
        : new PackCorrupt({
            reason: cause instanceof Error ? cause.message : "unreadable request",
          }),
  });

// ---------------------------------------------------------------------------
// Advertising
// ---------------------------------------------------------------------------

/**
 * A v0 ref advertisement: capabilities on the first line, after a NUL.
 *
 * Shared with receive-pack, whose advertisement has the same framing and
 * different contents.
 */
export const advertisement = (input: Advertised): Response =>
  framed(input.service, advertisementLines(input));

export interface Advertised {
  readonly service: "git-upload-pack" | "git-receive-pack";
  readonly capabilities: string;
  /** `<oid> <name>`, in the order they go out. */
  readonly lines: ReadonlyArray<string>;
  readonly shallow: Iterable<Oid>;
}

/** Smart HTTP's framing of a v0 advertisement: `# service=` and a flush first. */
export const framed = (
  service: Advertised["service"],
  lines: ReadonlyArray<Uint8Array>,
): Response =>
  new Response(concat([pkt(`# service=${service}\n`), FLUSH, ...lines]), {
    headers: headers(`application/x-${service}-advertisement`),
  });

/** A v0 advertisement's pkt-lines without HTTP's preamble. */
export const advertisementLines = (input: Advertised): ReadonlyArray<Uint8Array> => {
  const parts: Uint8Array[] = [];
  if (input.lines.length === 0) {
    // An empty repository still advertises capabilities, on a line whose
    // ref name is the placeholder git defined for exactly this case.
    parts.push(pkt(`${ZERO_OID} capabilities^{}\0${input.capabilities}\n`));
  } else {
    input.lines.forEach((line, index) => {
      parts.push(pkt(index === 0 ? `${line}\0${input.capabilities}\n` : `${line}\n`));
    });
  }
  for (const oid of input.shallow) parts.push(pkt(`shallow ${oid}\n`));
  parts.push(FLUSH);
  return parts;
};

/**
 * Protocol v2's advertisement: capabilities only, no refs.
 *
 * That is the whole point of v2 — a repository with fifty thousand refs no
 * longer sends all of them before the client can say it only wants one. The
 * refs come back from `ls-refs`, filtered by prefix.
 */
const advertiseV2 = (): ReadonlyArray<Uint8Array> => [
  pkt("version 2\n"),
  pkt(`${AGENT}\n`),
  pkt("ls-refs=unborn\n"),
  pkt("fetch=shallow\n"),
  pkt("object-format=sha1\n"),
  FLUSH,
];

/** `GET /info/refs?service=git-upload-pack`, in the version the client asked for. */
export const advertise = Effect.fn("UploadPack.advertise")(function* (
  version: 0 | 2,
  options: Options = {},
) {
  const lines = yield* advertiseLines(version, options);
  // v2 has no `# service=` preamble over HTTP either.
  return version === 2
    ? new Response(concat(lines), {
        headers: headers("application/x-git-upload-pack-advertisement"),
      })
    : framed("git-upload-pack", lines);
});

/** The advertisement without transport framing, sent when a duplex stream opens. */
export const advertiseLines = Effect.fn("UploadPack.advertiseLines")(function* (
  version: 0 | 2,
  options: Options = {},
) {
  if (version === 2) return advertiseV2();

  const repository = yield* Repository;
  const visible = options.visible ?? (() => true);
  const refs = (yield* repository.refs).filter(([name]) => visible(name));
  const head = yield* repository.head;

  // A detached HEAD holds the commit rather than the name of a ref — git
  // leaves one behind after `checkout <sha>`, a rebase or a bisect — and
  // there is no symbolic target to announce for it.
  const detached = isOid(head);
  const symref = detached ? "" : ` symref=HEAD:${head}`;

  const lines: string[] = [];
  const target = detached
    ? visible("HEAD")
      ? head
      : undefined
    : refs.find(([name]) => name === head)?.[1];
  if (target !== undefined) lines.push(`${target} HEAD`);

  // Hub and trust refs are left out of the v0 advertisement. A repository
  // with a year of review history has more hub refs than branches, and a
  // stock `git clone` would pay for all of them on every fetch to get
  // something it cannot read. Clients that want them ask by name — the
  // refspec is what carries the request, and `want` still serves the oids.
  // The genesis stays visible: it is one commit, and it is what lets any
  // client compute the RepoID and check it against what it trusts.
  for (const [name, oid] of refs) {
    if (Refspec.hiddenFromAdvertisement(name)) continue;
    lines.push(`${oid} ${name}`);
  }

  return advertisementLines({
    service: "git-upload-pack",
    capabilities: `multi_ack_detailed shallow deepen-since deepen-not side-band-64k${symref} ${AGENT}`,
    lines,
    shallow: yield* repository.shallow,
  });
});

// ---------------------------------------------------------------------------
// Answering a command
// ---------------------------------------------------------------------------

/**
 * The objects a fetch needs, computed strictly and retried once.
 *
 * An object can be absent by design while the tree naming it survives —
 * `Options.absent` is the caller saying which — so a strict closure fails the
 * moment anything has been removed that way, and asking "which absences are
 * accounted for" up front can be expensive on *every* fetch, including the
 * overwhelming majority that never touch such an object at all.
 *
 * So the strict walk goes first and pays nothing, and only a walk that
 * actually hits a missing object asks. An absence nobody accounts for fails
 * the retry too, which is the corruption it is.
 */
export const plan = Effect.fn("UploadPack.plan")(function* (
  request: Pick<Fetch, "wants" | "haves" | "clientShallow" | "depth" | "since" | "notRefs">,
  options: Pick<Options, "absent" | "limits"> = {},
) {
  const limits = options.limits ?? defaultLimits;
  const { absent } = options;
  return yield* Effect.gen(function* () {
    const repository = yield* Repository;
    if (absent === undefined) return yield* repository.fetch(request);

    // A deepening fetch assembles its object set without reading blobs, so it
    // cannot notice an absent one and would succeed with it in the plan — and
    // the failure would then land in `packOids`, after the 200 and the
    // boundary lines had gone out. There is nothing to retry from there, so
    // that path pays for the exclusion up front. It is also the rare one:
    // ordinary clones and fetches take the strict walk below and pay nothing.
    const deepening =
      request.depth !== undefined || request.since !== undefined || request.notRefs.length > 0;
    // Not swallowed. An exclusion this could not compute is an exclusion the
    // plan does not have, and the request would then fail inside `packOids`
    // — after the 200 and the boundary lines — which is precisely the
    // outcome computing it up front exists to avoid.
    if (deepening) return yield* repository.fetch({ ...request, exclude: yield* absent });

    // Only a *missing object* is worth a second look; a storage fault is not
    // something an exclusion explains, and retrying it would pay for the
    // caller's answer to fail the same way twice.
    const strict = yield* repository
      .fetch(request)
      .pipe(Effect.catchTag("ObjectNotFound", () => Effect.succeed(null)));
    if (strict !== null) return strict;

    return yield* repository.fetch({ ...request, exclude: yield* absent });
  }).pipe(
    Effect.provideService(
      TraversalBudget.TraversalBudget,
      TraversalBudget.make(limits.fetchGraphSteps),
    ),
  );
});

/**
 * The offered haves this repository holds, in offered order — the one
 * negotiation computation v0 and v2 share. `all` is the dialect switch:
 * single-ACK stops at the first hit (nothing reads a second), multi-ack
 * checks the whole prefix with bounded concurrency.
 */
const commonOf = (
  repository: Repository["Service"],
  haves: ReadonlyArray<Oid>,
  all: boolean,
): Effect.Effect<ReadonlyArray<Oid>, StorageFailure> =>
  Effect.gen(function* () {
    if (!all) {
      for (const have of haves) {
        if (yield* repository.contains(have)) return [have];
      }
      return [];
    }
    const held = yield* Effect.forEach(haves, (have) => repository.contains(have), {
      concurrency: 16,
    });
    return haves.filter((_, index) => held[index] === true);
  });

/** Under `wants: "tips"`, refuse a want that is not a visible ref's value. */
const admit = (
  request: Fetch,
  options: Options,
): Effect.Effect<void, Invalid | StorageFailure, Repository> =>
  Effect.gen(function* () {
    if (options.wants !== "tips") return;
    const repository = yield* Repository;
    const visible = options.visible ?? (() => true);
    const tips = new Set<string>(
      (yield* repository.refs).filter(([name]) => visible(name)).map(([, oid]) => oid),
    );
    const head = yield* repository.head;
    if (isOid(head) && visible("HEAD")) tips.add(head);
    for (const want of request.wants) {
      if (!tips.has(want)) return yield* invalid("want", `not our ref ${want}`);
    }
  });

const packed = (
  prelude: Uint8Array,
  pack: Stream.Stream<Uint8Array, GitError>,
  sideband: boolean,
) =>
  new Response(
    Stream.toReadableStream(
      Stream.concat(
        Stream.fromIterable([prelude]),
        // Multiplexed when asked for: pack bytes on band 1, and a flush to
        // close the stream, which an unmultiplexed body does not need.
        sideband
          ? Stream.concat(
              pack.pipe(Stream.flatMap((bytes) => Stream.fromIterable(bandChunks(bytes)))),
              Stream.fromIterable([FLUSH]),
            )
          : pack,
      ),
    ),
    { headers: headers(RESULT) },
  );

const fetchV0 = (request: Fetch, options: Options): Effect.Effect<Response, GitError, Repository> =>
  Effect.gen(function* () {
    const repository = yield* Repository;
    const { wants, haves, done, multiAck } = request;
    const deepening =
      request.depth !== undefined || request.since !== undefined || request.notRefs.length > 0;

    // Which of the offered haves this repository possesses. Without
    // multi_ack the first hit is the whole answer — a single-ACK client
    // stops offering the moment it gets one, so checking further haves would
    // be work nothing reads. With `multi_ack_detailed` every hit matters —
    // each one is a base the pack can be cut at — so all of them are
    // checked, concurrently: the offered prefix regrows every stateless
    // round, and paying one storage round-trip per have back-to-back would
    // stack that latency ahead of the first ACK byte.
    const common = yield* commonOf(repository, haves, multiAck);
    const last = common.at(-1);

    // A plain negotiation round is answered without a fetch plan at all: it
    // replies acknowledgments and waits to be asked again, so computing the
    // closure here would be a full walk per round, thrown away each time.
    // `canServe` is the exception, and a deliberate one — its bounded walk
    // is what earns the `ready` that ends the conversation early.
    if (!done && !deepening) {
      const lines = multiAck
        ? [
            ...common.map((oid) => pkt(`ACK ${oid} common\n`)),
            ...(last !== undefined && (yield* repository.canServe(wants, common))
              ? [pkt(`ACK ${last} ready\n`)]
              : []),
            // Every non-done round ends with NAK — the round's terminator
            // in the multi_ack dialects, not a contradiction of the ACKs.
            pkt("NAK\n"),
          ]
        : [last === undefined ? pkt("NAK\n") : pkt(`ACK ${last}\n`)];
      return new Response(concat(lines), { headers: headers(RESULT) });
    }

    const planned = yield* plan(request, options);

    /**
     * The boundary section comes before anything else, and only when the
     * client asked to deepen — it is how the client learns which commits to
     * record as having hidden parents.
     */
    const boundary = !deepening
      ? []
      : [
          ...planned.shallow.map((oid) => pkt(`shallow ${oid}\n`)),
          ...planned.unshallow.map((oid) => pkt(`unshallow ${oid}\n`)),
          FLUSH,
        ];

    if (!done) {
      // A deepen round is answered with the boundary section and its flush
      // *alone*, and the difference is not cosmetic: fetch-pack reads exactly
      // that much before deciding what to ask for next, and a trailing NAK
      // leaves it reading a pack that is not there.
      return new Response(concat(boundary), { headers: headers(RESULT) });
    }

    // The done round restates the acknowledgments a stateless server never
    // saw itself send: `common` lines first under multi_ack_detailed —
    // fetch-pack reads them again before the final line — then the bare
    // `ACK`/`NAK` that says the pack follows.
    const acks = multiAck ? common.map((oid) => pkt(`ACK ${oid} common\n`)) : [];
    const prelude = concat([
      ...boundary,
      ...acks,
      last === undefined ? pkt("NAK\n") : pkt(`ACK ${last}\n`),
    ]);
    return packed(prelude, repository.packOids(planned.oids), request.sideband);
  });

/** A shared line count across a stream's requests, under `negotiationLines`. */
interface LineBudget {
  used: number;
  readonly limit: number;
}

const counted = async (reader: PktReader, budget: LineBudget) => {
  const item = await reader.next();
  if (item !== "flush" && item !== "eof" && ++budget.used > budget.limit) throw over(budget.limit);
  return item;
};

/**
 * The want section of a stateful v0 request: wants, shallows and deepen
 * lines up to its flush. `null` when the client wants nothing — a bare flush,
 * or a closed stream, which is how `ls-remote` ends.
 */
const wantSection = async (reader: PktReader, budget: LineBudget): Promise<Fetch | null> => {
  const into = draft();
  let sideband = false;
  let multiAck = false;
  for (;;) {
    const item = await counted(reader, budget);
    if (item === "eof") return null;
    if (item === "flush") {
      if (into.wants.length === 0) return null;
      return { _tag: "Fetch", version: 0, ...into, sideband, multiAck };
    }
    if (item === "delim" || item === "end") continue;
    let line = text(item);
    // Capabilities ride on the first want, as `readV0` reads them.
    if (into.wants.length === 0 && line.startsWith("want ")) {
      const requested = line.slice(45).trim().split(" ");
      sideband = requested.includes("side-band-64k");
      multiAck = requested.includes("multi_ack_detailed");
      line = line.slice(0, 45).trimEnd();
    }
    if (line.startsWith("have ") || line === "done" || !argument(into, line)) {
      throw invalid("upload-pack", `unexpected line ${quote(line)} before the want list ended`);
    }
  }
};

/** One round of haves, to its flush or to `done`; `closed` if the client hung up. */
const haveRound = async (
  reader: PktReader,
  budget: LineBudget,
): Promise<{
  readonly haves: ReadonlyArray<Oid>;
  readonly done: boolean;
  readonly closed: boolean;
}> => {
  const haves: Oid[] = [];
  for (;;) {
    const item = await counted(reader, budget);
    if (item === "eof") return { haves, done: false, closed: true };
    if (item === "flush") return { haves, done: false, closed: false };
    if (item === "delim" || item === "end") continue;
    const line = text(item);
    if (line === "done") return { haves, done: true, closed: false };
    if (!line.startsWith("have ")) throw invalid("upload-pack", `unexpected line ${quote(line)}`);
    haves.push(oidOf("have", line.slice(5)));
  }
};

/**
 * Protocol v0 on a duplex stream (git over SSH), where negotiation is
 * stateful, as `git upload-pack` without `--stateless-rpc` speaks it: the want
 * list to its flush, the shallow boundary straight away when deepening, then
 * rounds of haves the server remembers, each answered once, until `done`; then
 * the pack. Haves are never resent, so they accumulate here.
 *
 * Under `multi_ack_detailed` a round is answered with `ACK <oid> common` for
 * each newly common have, `ACK <oid> ready` once `canServe` proves a pack can
 * be cut, and a closing `NAK`. Single-ACK sends one `ACK` at the first common
 * have and `NAK` only while there is none. `done` gets a bare `ACK <last>`
 * under multi-ack, or `NAK` when nothing was common.
 */
export const negotiateV0 = Effect.fn("UploadPack.negotiateV0")(function* <E>(
  reader: PktReader,
  write: (bytes: Uint8Array) => Effect.Effect<void, E>,
  options: Options = {},
) {
  const repository = yield* Repository;
  const budget: LineBudget = {
    used: 0,
    limit: (options.limits ?? defaultLimits).negotiationLines,
  };
  const request = yield* reading(() => wantSection(reader, budget));
  if (request === null) return;
  yield* admit(request, options);

  const deepening =
    request.depth !== undefined || request.since !== undefined || request.notRefs.length > 0;
  if (deepening) {
    const boundary = yield* plan({ ...request, haves: [] }, options);
    yield* write(
      concat([
        ...boundary.shallow.map((oid) => pkt(`shallow ${oid}\n`)),
        ...boundary.unshallow.map((oid) => pkt(`unshallow ${oid}\n`)),
        FLUSH,
      ]),
    );
  }

  const common: Oid[] = [];
  const offered = new Set<Oid>();
  let ready = false;
  for (;;) {
    const round = yield* reading(() => haveRound(reader, budget));
    if (round.closed) return;
    const fresh = round.haves.filter((oid) => !offered.has(oid));
    for (const oid of fresh) offered.add(oid);
    // Single-ACK only ever reads the first common have.
    const found =
      request.multiAck || common.length === 0
        ? yield* commonOf(repository, fresh, request.multiAck)
        : [];
    const out: Uint8Array[] = [];
    if (request.multiAck) {
      out.push(...found.map((oid) => pkt(`ACK ${oid} common\n`)));
      common.push(...found);
      const last = common.at(-1);
      if (round.done) {
        out.push(last === undefined ? pkt("NAK\n") : pkt(`ACK ${last}\n`));
      } else {
        if (!ready && last !== undefined && (yield* repository.canServe(request.wants, common))) {
          ready = true;
          out.push(pkt(`ACK ${last} ready\n`));
        }
        out.push(pkt("NAK\n"));
      }
    } else {
      const first = found[0];
      if (first !== undefined) {
        common.push(first);
        out.push(pkt(`ACK ${first}\n`));
      } else if (common.length === 0) {
        out.push(pkt("NAK\n"));
      }
    }
    if (out.length > 0) yield* write(concat(out));
    if (round.done) break;
  }

  const planned = yield* plan({ ...request, haves: common }, options);
  const pack = repository.packOids(planned.oids);
  yield* Stream.runForEach(
    request.sideband
      ? pack.pipe(Stream.flatMap((bytes) => Stream.fromIterable(bandChunks(bytes))))
      : pack,
    write,
  );
  if (request.sideband) yield* write(FLUSH);
});

/**
 * `fetch`: the same negotiation as v0, in named sections.
 *
 * The packfile section is always multiplexed in v2 — side-band is not a
 * capability here, it is the format — so the `sideband` flag v0 carries has
 * no counterpart.
 */
const fetchV2 = (request: Fetch, options: Options): Effect.Effect<Response, GitError, Repository> =>
  Effect.gen(function* () {
    const repository = yield* Repository;
    const { wants, haves, done } = request;
    const deepening =
      request.depth !== undefined || request.since !== undefined || request.notRefs.length > 0;

    // Without `done` the client is still negotiating: acknowledge what is
    // common, and only continue into a pack when `canServe` proves one can
    // be cut at the common set. `ready` on the first shared commit — the
    // eager version — would end negotiation with whatever base happened to
    // come first, which is single-ACK's fat-pack mistake in v2 syntax. The
    // acknowledgments section is built once; the round's outcome only
    // decides how it closes — flush and come back, or `ready` and the pack
    // in the same response.
    const acks: Uint8Array[] = [];
    if (!done) {
      const common = yield* commonOf(repository, haves, true);
      const ready = common.length > 0 && (yield* repository.canServe(wants, common));

      acks.push(pkt("acknowledgments\n"));
      if (common.length === 0) acks.push(pkt("NAK\n"));
      else for (const oid of common) acks.push(pkt(`ACK ${oid}\n`));

      if (!ready) {
        return new Response(concat([...acks, FLUSH]), { headers: headers(RESULT) });
      }
      acks.push(pkt("ready\n"), DELIM);
    }

    const planned = yield* plan(request, options);

    const prelude: Uint8Array[] = [...acks];
    if (deepening || planned.shallow.length > 0 || planned.unshallow.length > 0) {
      prelude.push(pkt("shallow-info\n"));
      for (const oid of planned.shallow) prelude.push(pkt(`shallow ${oid}\n`));
      for (const oid of planned.unshallow) prelude.push(pkt(`unshallow ${oid}\n`));
      prelude.push(DELIM);
    }
    prelude.push(pkt("packfile\n"));

    return packed(concat(prelude), repository.packOids(planned.oids), true);
  });

/**
 * `ls-refs`: the refs a client asks for, rather than every ref there is.
 *
 * `peel` and `symrefs` are opt-in for the same reason — an annotated tag's
 * target and HEAD's symbolic name both cost a read, and most callers want
 * neither.
 */
const lsRefs = (request: LsRefs, options: Options): Effect.Effect<Response, GitError, Repository> =>
  Effect.gen(function* () {
    const repository = yield* Repository;
    const visible = options.visible ?? (() => true);
    const refs = (yield* repository.refs).filter(([name]) => visible(name));
    const head = yield* repository.head;
    const { prefixes, peel, symrefs, unborn } = request;

    const matches = (name: string) =>
      prefixes.length === 0 || prefixes.some((prefix) => name.startsWith(prefix));

    const lines: Uint8Array[] = [];

    // Detached: HEAD is the commit itself, and has no symbolic target.
    const detached = isOid(head);
    const target = symrefs && !detached ? ` symref-target:${head}` : "";
    const headOid = detached
      ? visible("HEAD")
        ? head
        : undefined
      : refs.find(([name]) => name === head)?.[1];
    if (matches("HEAD")) {
      if (headOid !== undefined) {
        lines.push(pkt(`${headOid} HEAD${target}\n`));
      } else if (unborn && !detached) {
        // A repository with no commits still has a HEAD, and v2 has a way to
        // say so — which is what lets a clone of an empty repo set up the
        // right branch name rather than guessing.
        lines.push(pkt(`unborn HEAD${target}\n`));
      }
    }

    for (const [name, oid] of refs) {
      if (!matches(name)) continue;
      // v2's advertisement, and so subject to the same hiding as v0's — with
      // the exception v2 is able to express and v0 is not. Hiding is about
      // sparing a stock clone an event per comment, not about withholding
      // state: a client that *names* the namespace is asking for it, and this
      // is the only way it can ever be fetched, since v0 withholds it too.
      //
      // The prefix has to name a hidden namespace itself, not merely overlap
      // one. `ref-prefix refs/` is what "everything" looks like, and answering
      // it with hub state would be the default this exists to avoid.
      if (
        Refspec.hiddenFromAdvertisement(name) &&
        !prefixes.some((prefix) => name.startsWith(prefix) && Refspec.namesHiddenNamespace(prefix))
      ) {
        continue;
      }
      let line = `${oid} ${name}`;
      if (peel && name.startsWith("refs/tags/")) {
        const peeled = yield* repository.readTag(oid).pipe(
          Effect.map((tag) => tag.object),
          // A lightweight tag points straight at its target: nothing to peel.
          Effect.catchTag("ObjectNotFound", () => Effect.succeed(null)),
        );
        if (peeled !== null) line += ` peeled:${peeled}`;
      }
      lines.push(pkt(`${line}\n`));
    }

    lines.push(FLUSH);
    return new Response(concat(lines), { headers: headers(RESULT) });
  });

/** Answer a `Command` that `read` produced. The request body is not needed. */
export const respond = Effect.fn("UploadPack.respond")(function* (
  command: Command,
  options: Options = {},
) {
  switch (command._tag) {
    case "Probe":
      return new Response(null, { headers: headers(RESULT) });
    case "LsRefs":
      return yield* lsRefs(command, options);
    case "Fetch":
      yield* admit(command, options);
      return yield* command.version === 2 ? fetchV2(command, options) : fetchV0(command, options);
  }
});

/** `POST /git-upload-pack` — wants and haves in, ACK/NAK and a pack out. */
export const serve = Effect.fn("UploadPack.serve")(function* (
  request: Request,
  options: Options = {},
) {
  const limits = options.limits ?? defaultLimits;
  const input = yield* RequestBody.open(
    request,
    limits.negotiationBytes,
    "negotiation bytes",
    true,
  );
  // v2 is a different conversation, and the client announces it in a
  // header rather than in the body — so the version is known before a
  // single pkt-line is read.
  const command = yield* read(input, versionOf(request), limits);
  return yield* respond(command, options);
}, Effect.scoped);

/**
 * Route a request whose repository is already resolved — the caller scoped
 * the `Repository` layer and authorized the read, so the path in front of
 * these suffixes is its business. `null` means "not an upload-pack request".
 */
export const handle = (
  request: Request,
  options: Options = {},
): Effect.Effect<Response | null, GitError, Repository> =>
  Effect.suspend(() => {
    const url = new URL(request.url);
    const segments = url.pathname.split("/").filter((segment) => segment !== "");
    const last = segments.at(-1);

    if (
      request.method === "GET" &&
      last === "refs" &&
      segments.at(-2) === "info" &&
      url.searchParams.get("service") === "git-upload-pack"
    ) {
      return advertise(versionOf(request), options);
    }
    if (request.method === "POST" && last === "git-upload-pack") return serve(request, options);
    return Effect.succeed(null);
  });
