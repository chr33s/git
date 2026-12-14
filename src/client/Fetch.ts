/**
 * The client half of smart HTTP — enough to clone, and to fetch.
 *
 * Advertisement, then the `have`/`ACK` negotiation, then a final `done` round
 * whose pack streams into the target stores through the same `Pack.unpack` the
 * server uses. Serves the Artifacts provider's `import` and the CLI's `clone`
 * from one implementation — a clone is this with nothing to offer.
 *
 * Platform-neutral end to end: `fetch`, web streams, and `Pack.ts`'s own
 * pull-based inflate (`git/Inflate.ts`) — `Browser.test.ts` executes a full
 * clone inside real Chromium to hold the claim.
 */
import { Effect, Layer, type Scope, Stream } from "effect";

import {
  Invalid,
  type ObjectNotFound,
  type PackCorrupt,
  type StorageFailure,
} from "../git/Error.ts";
import * as Pack from "../git/Pack.ts";
import * as Refspec from "../git/Refspec.ts";
import { noPacks } from "../git/Packed.ts";
import * as GitRepository from "../git/Repository.ts";
import { Repository } from "../git/Repository.ts";
import { isOid, type ObjectStore, type Oid, type RefStore, type RefUpdate } from "../git/Store.ts";
import { ObjectStore as ObjectStoreTag, RefStore as RefStoreTag } from "../git/Store.ts";
import { PktReader } from "../git/Pkt.ts";
import { type Authorize, fetchAuthorized, operationOf } from "./Authorize.ts";
import * as Ssh from "./Ssh.ts";
import * as Transport from "./Transport.ts";

export type { Authorize };

const decoder = new TextDecoder();
const encoder = new TextEncoder();

export interface RemoteRef {
  readonly oid: Oid;
  readonly name: string;
}

/** The two ports a fetch writes through; the caller owns their lifetime. */
export interface FetchStores {
  readonly objects: ObjectStore["Service"];
  readonly refs: RefStore["Service"];
}

const unreachable = (reason: string) => new Invalid({ field: "remote", reason });

/**
 * A response body as the chunks it delivers. Every runtime this client targets
 * can iterate a `ReadableStream` natively, but the lib this project compiles
 * against does not say so — and Safari genuinely cannot — so the stream is
 * read through an explicit reader, which is true everywhere.
 */
const chunks = async function* (stream: ReadableStream<Uint8Array>): AsyncIterable<Uint8Array> {
  const reader = stream.getReader();
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done === true) return;
      yield value;
    }
  } finally {
    reader.releaseLock();
  }
};

interface Advertisement {
  readonly refs: ReadonlyArray<RemoteRef>;
  /** What the first ref line carried after its NUL — the server's offer. */
  readonly capabilities: ReadonlySet<string>;
  readonly shallow: ReadonlyArray<Oid>;
}

const advertisedRefs = async (body: ReadableStream<Uint8Array> | null): Promise<Advertisement> => {
  const capabilities = new Set<string>();
  const refs: RemoteRef[] = [];
  const shallow: Oid[] = [];
  if (body === null) return { refs, capabilities, shallow };
  const reader = new PktReader(chunks(body));
  for (;;) {
    const item = await reader.next();
    if (item === "eof") break;
    // `delim`/`end` belong to protocol v2; this is a v0 advertisement, so
    // they are nothing to act on either way.
    if (item === "flush" || item === "delim" || item === "end") continue;
    const line = decoder.decode(item).replace(/\n$/, "");
    if (line.startsWith("# service=")) continue;
    if (line.startsWith("shallow ")) {
      const boundary = line.slice(8);
      if (isOid(boundary)) shallow.push(boundary);
      continue;
    }
    const oid = line.slice(0, 40);
    const [name = "", caps] = line.slice(41).split("\0");
    // Capabilities ride the first ref line — or the `capabilities^{}`
    // placeholder an empty repository advertises them on instead.
    if (caps !== undefined) for (const cap of caps.split(" ")) capabilities.add(cap);
    if (isOid(oid) && name.length > 0 && name !== "capabilities^{}") refs.push({ oid, name });
  }
  return { refs, capabilities, shallow };
};

/**
 * Which branch the remote's `HEAD` points at, as the remote itself says.
 *
 * git advertises this as a `symref=HEAD:refs/heads/<name>` capability, and it
 * is the only statement of the fact: matching by oid instead guesses, and
 * guesses wrong exactly where it matters — two branches at the same commit
 * (a release cut this morning, a fork's mirror) make the answer whichever the
 * server happened to list first, and a detached `HEAD` makes it a branch that
 * is not the default at all.
 */
const symrefHead = (capabilities: ReadonlySet<string>): string | null => {
  const prefix = "symref=HEAD:";
  for (const capability of capabilities) {
    if (capability.startsWith(prefix)) return capability.slice(prefix.length);
  }
  return null;
};

/** `fetch` rejects credentials in URLs, so a token travels as a header. */
const authorization = (token: string | undefined): Record<string, string> =>
  token === undefined ? {} : { authorization: `Bearer ${token}` };

export const advertisement = Effect.fn("Fetch.advertisement")(function* (
  url: string,
  options?: { readonly token?: string | undefined; readonly authorize?: Authorize | undefined },
) {
  const transport = yield* Transport.current;
  return yield* Effect.tryPromise({
    try: async (signal) => {
      const target = `${url}/info/refs?service=git-upload-pack`;
      const response = await fetchAuthorized(
        target,
        { headers: authorization(options?.token), signal },
        { operation: operationOf("GET", target), commands: [] },
        options?.authorize,
        undefined,
        transport,
      );
      if (!response.ok) throw new Error(`advertisement returned ${response.status}`);
      const advertised = await advertisedRefs(response.body);
      // Follow discovery's final repository URL for every later round, as
      // Git does: an old repository location may redirect only discovery.
      const resolved = new URL(response.url || target);
      let base = url;
      if (resolved.pathname.endsWith("/info/refs")) {
        resolved.pathname = resolved.pathname.slice(0, -"/info/refs".length);
        resolved.search = "";
        resolved.hash = "";
        base = resolved.href.replace(/\/$/, "");
      }
      return {
        ...advertised,
        url: base,
        token: new URL(base).origin === new URL(url).origin ? options?.token : undefined,
      };
    },
    catch: (cause) => unreachable(String(cause)),
  });
});

/**
 * Protocol v2's `ls-refs`, for the refs a v0 advertisement does not carry.
 *
 * The server keeps `refs/hub/*` and `refs/meta/trust/*` out of the v0
 * advertisement, so that a stock clone does not pay for a year of review
 * history it cannot read. The cost of that decision is this: a client that
 * *does* want them has to ask by name, and v2 is where asking by name exists.
 *
 * Only reached when a refspec names one of those namespaces, so an ordinary
 * clone still makes exactly the requests it always did.
 */
const lsRefsV2 = Effect.fn("Fetch.lsRefsV2")(function* (
  url: string,
  prefixes: ReadonlyArray<string>,
  token: string | undefined,
  authorize?: Authorize,
) {
  const transport = yield* Transport.current;
  return yield* Effect.tryPromise({
    try: async (signal) => {
      const lines = [
        pktLine("command=ls-refs\n"),
        "0001",
        ...prefixes.map((prefix) => pktLine(`ref-prefix ${prefix}\n`)),
        "0000",
      ].join("");

      const response = await fetchAuthorized(
        `${url}/git-upload-pack`,
        {
          method: "POST",
          headers: {
            "content-type": "application/x-git-upload-pack-request",
            // The version travels in a header, not the body: the server has to
            // know which conversation this is before it reads a pkt-line.
            "git-protocol": "version=2",
            ...authorization(token),
          },
          body: lines,
          signal,
        },
        { operation: "git-upload-pack", commands: [] },
        authorize,
        undefined,
        transport,
      );
      // A server with no v2 to offer answers 404 or 501, and has no hub state
      // either. Anything else is a failure the caller has to see, or a
      // replication run reports success having fetched nothing, revocations
      // included — and this is only ever called when the caller *needs* the
      // hidden namespaces, which no other request can reach.
      //
      // 400 is not on that list, deliberately. It is what this project's own
      // upload-pack answers when the `Git-Protocol` header did not arrive —
      // a proxy that strips unknown headers is the ordinary cause — so reading
      // it as "no v2 here" turned the one misconfiguration that breaks hub
      // replication into a silent success.
      if (response.status === 404 || response.status === 501) return [];
      if (!response.ok) throw new Error(`ls-refs returned ${response.status}`);
      if (response.body === null) return [];

      const refs: RemoteRef[] = [];
      const reader = new PktReader(chunks(response.body));
      for (;;) {
        const item = await reader.next();
        if (item === "eof" || item === "flush" || item === "end") break;
        if (item === "delim") continue;
        // `<oid> <name>` and, for HEAD, a trailing `symref-target:` this
        // caller has no use for.
        const [oid = "", name = ""] = decoder.decode(item).replace(/\n$/, "").split(" ");
        if (isOid(oid) && name.length > 0) refs.push({ oid, name });
      }
      return refs;
    },
    catch: (cause) => unreachable(String(cause)),
  });
});

/** The refs a remote advertises for fetching, `HEAD` included. */
export const lsRemote = Effect.fn("Fetch.lsRemote")(function* (
  url: string,
  options?: { readonly token?: string | undefined },
) {
  return (yield* advertisement(url, options)).refs;
});

export interface FetchResult {
  readonly refs: ReadonlyArray<RefUpdate>;
  /**
   * Branches the remote moved somewhere this one cannot follow.
   *
   * A non-fast-forward is refused rather than applied — that is what keeps a
   * local commit from becoming unreachable — but refusing silently is how a
   * mirror stops tracking a branch and nobody notices. `git fetch` prints
   * `! [rejected] main -> main (non-fast-forward)`; this is that line's data.
   */
  readonly rejected: ReadonlyArray<{ readonly name: string; readonly oid: Oid }>;
  /** The branch the remote's `HEAD` points at, when it can be named. */
  readonly defaultBranch: string | undefined;
}

/**
 * How many `have` lines a fetch offers before it stops looking for a better
 * base, and how many of them go in one round. Both are git's own defaults.
 *
 * The cap is what keeps a client with a decade of history from spending the
 * fetch listing it: every round of a stateless conversation repeats every
 * have sent so far, so the bytes grow with the square of the count. Hitting
 * the cap costs pack size and nothing else — the server sends everything the
 * haves it did see fail to cover, so a truncated offer is a larger pack, never
 * a wrong one.
 */
const MAX_HAVES = 256;
const HAVES_PER_ROUND = 32;

/**
 * Which capabilities to request — and only from what the advertisement
 * offered: asking for a capability the remote did not agree to is how a
 * client ends up parsing a format the server never sent.
 *
 * `multi_ack_detailed` is the one worth asking for. Under it the server tags
 * every common have (`ACK <oid> common`) instead of closing the conversation
 * on the first hit, and says `ready` the moment a pack can be cut — so a
 * client with several branches gets all of its bases counted, and usually in
 * fewer rounds. `side-band-64k` is advertised but never requested: the pack
 * is read straight off the response body, and the capability would only add
 * a demultiplexing layer.
 */
const requestedCapabilities = (offered: ReadonlySet<string>): ReadonlyArray<string> =>
  offered.has("multi_ack_detailed") ? ["multi_ack_detailed"] : [];

// The length is of the bytes on the wire, not of the string's code units: a
// pkt-line's four hex digits are a byte count, and a ref prefix carrying
// anything outside ASCII would declare a frame shorter than it sent, leaving
// the server to read the tail of one line as the header of the next.
const pktLine = (line: string) =>
  `${(encoder.encode(line).length + 4).toString(16).padStart(4, "0")}${line}`;

/**
 * One request body: the wants, then the haves offered so far.
 *
 * The whole prefix repeats every round because smart HTTP is stateless-rpc —
 * the server that answers the second round has no memory of the first.
 */
const negotiation = (input: {
  readonly wants: ReadonlyArray<Oid>;
  readonly haves: ReadonlyArray<Oid>;
  readonly done: boolean;
  readonly depth?: number | undefined;
  readonly shallow?: ReadonlyArray<Oid> | undefined;
  /** Requested on the first `want`, space-separated after the oid. */
  readonly capabilities: ReadonlyArray<string>;
}): Uint8Array<ArrayBuffer> =>
  encoder.encode(
    [
      ...input.wants.map((oid, index) =>
        pktLine(
          `want ${oid}${
            index === 0 ? input.capabilities.map((name) => ` ${name}`).join("") : ""
          }\n`,
        ),
      ),
      ...(input.shallow ?? []).map((oid) => pktLine(`shallow ${oid}\n`)),
      ...(input.depth === undefined ? [] : [pktLine(`deepen ${input.depth}\n`)]),
      "0000",
      ...input.haves.map((oid) => pktLine(`have ${oid}\n`)),
      input.done ? pktLine("done\n") : "0000",
    ].join(""),
  );

/** One POST to upload-pack; what comes back is the response body's chunks. */
const uploadPack = async (
  url: string,
  token: string | undefined,
  body: Uint8Array<ArrayBuffer>,
  signal: AbortSignal,
  authorize: Authorize | undefined,
  transport: typeof globalThis.fetch,
): Promise<AsyncIterable<Uint8Array>> => {
  const response = await fetchAuthorized(
    `${url}/git-upload-pack`,
    {
      method: "POST",
      headers: {
        "content-type": "application/x-git-upload-pack-request",
        ...authorization(token),
      },
      body,
      signal,
    },
    { operation: "git-upload-pack", commands: [] },
    authorize,
    undefined,
    transport,
  );
  if (!response.ok || response.body === null) {
    throw new Error(`upload-pack returned ${response.status}`);
  }
  return chunks(response.body);
};

/**
 * The local repository over the caller's stores, for the history walk alone.
 *
 * `noPacks` is not a claim that there are none — only `gc`/`repack` consult
 * that port, and the reads below go through the object store the caller
 * handed in, which is already pack-aware wherever its backend is.
 */
const localRepository = (stores: FetchStores): Layer.Layer<Repository> =>
  GitRepository.layer.pipe(
    Layer.provide(GitRepository.hooksNoop),
    Layer.provide(Layer.succeed(ObjectStoreTag, stores.objects)),
    Layer.provide(Layer.succeed(RefStoreTag, stores.refs)),
    Layer.provide(noPacks),
  );

/**
 * Which of a remote's own shallow roots this repository now needs.
 *
 * A remote's advertisement lists every boundary *it* has, and most of them
 * say nothing about this repository: one whose commit never arrived bounds
 * nothing here, and one whose parents are already held — a full clone
 * fetching from a shallow mirror of itself — would cut history this
 * repository actually has, stopping `log`, `merge-base` and every ancestry
 * check there. A root is adopted only where the fetch left its commit
 * present and a parent missing, which is what `git fetch --update-shallow`
 * adds; `git`'s default is to refuse such refs instead.
 */
export const neededShallow = Effect.fn("Fetch.neededShallow")(function* (
  roots: ReadonlyArray<Oid>,
) {
  const repository = yield* Repository;
  const needed: Oid[] = [];
  for (const root of new Set(roots)) {
    if (!(yield* repository.contains(root))) continue;
    const { parents } = yield* repository.readCommit(root);
    for (const parent of parents) {
      if (!(yield* repository.contains(parent))) {
        needed.push(root);
        break;
      }
    }
  }
  return needed;
});

/**
 * The commits to offer as `have`, newest first.
 *
 * Newest first is what makes 32 lines usually enough: a shared base sits near
 * the tips, not deep in history, so the first round is the one that lands.
 * First-parent only, because that is the walk `Repository.log` does — a have
 * is a hint rather than an inventory, and missing a side branch costs pack
 * size, not correctness.
 */
const localHaves = Effect.fn("Fetch.haves")(function* (stores: FetchStores) {
  const tips = yield* stores.refs.list();
  if (tips.length === 0) return [];

  const dated = new Map<Oid, number>();
  yield* Effect.gen(function* () {
    const repository = yield* Repository;
    for (const [, tip] of tips) {
      const commits = yield* Stream.runCollect(
        repository.log(tip, { limit: MAX_HAVES }).pipe(
          // A ref whose history is not all here — an interrupted clone, a
          // shallow one — still contributes the part that is.
          Stream.catch(() => Stream.empty),
        ),
      );
      for (const commit of commits) dated.set(commit.oid, commit.committer.at.getTime());
    }
  }).pipe(Effect.provide(localRepository(stores)));

  return [...dated]
    .sort(([, left], [, right]) => right - left)
    .slice(0, MAX_HAVES)
    .map(([oid]) => oid);
});

/**
 * The acknowledgment lines a response opens with, and the bytes after them.
 *
 * There is no count and no delimiter between the two. Stock upload-pack emits
 * one `ACK <oid>` per have it recognises — not the single line the protocol
 * description reads like — and the packfile starts immediately after the last
 * of them. What tells them apart is that a pkt-line begins with four hex
 * digits and a pack begins with `PACK`, so the lines are read until the length
 * header stops being a number, and those four bytes are the pack's own magic.
 *
 * `PktReader` cannot do this: a length it cannot parse is corruption as far as
 * it is concerned, and by the time it says so the four bytes are gone.
 */
const prelude = async (
  body: AsyncIterable<Uint8Array>,
): Promise<{
  readonly lines: ReadonlyArray<string>;
  readonly rest: AsyncIterable<Uint8Array>;
}> => {
  const iterator = body[Symbol.asyncIterator]();
  let buffered = new Uint8Array(0);

  const buffer = async (least: number): Promise<boolean> => {
    while (buffered.length < least) {
      const next = await iterator.next();
      if (next.done === true) return false;
      const grown = new Uint8Array(buffered.length + next.value.length);
      grown.set(buffered);
      grown.set(next.value, buffered.length);
      buffered = grown;
    }
    return true;
  };

  const lines: string[] = [];
  for (;;) {
    if (!(await buffer(4))) break;
    const header = decoder.decode(buffered.subarray(0, 4));
    if (!/^[0-9a-f]{4}$/.test(header)) break;
    const length = Number.parseInt(header, 16);
    // 0000/0001/0002 are the flush, delimiter and response-end packets: four
    // bytes each and nothing to read past them.
    if (length < 4) {
      buffered = buffered.subarray(4);
      continue;
    }
    if (!(await buffer(length))) break;
    lines.push(decoder.decode(buffered.subarray(4, length)).replace(/\n$/, ""));
    buffered = buffered.subarray(length);
  }

  const head = buffered;
  return {
    lines,
    rest: (async function* () {
      try {
        if (head.length > 0) yield head;
        for (;;) {
          const next = await iterator.next();
          if (next.done === true) return;
          yield next.value;
        }
      } finally {
        await iterator.return?.();
      }
    })(),
  };
};

/**
 * Whether a round's acknowledgments end the negotiation.
 *
 * Single-ACK has two answers: a bare `ACK <oid>` means the server found a base
 * and wants `done` next, `NAK` means keep offering. Under `multi_ack_detailed`
 * — requested whenever the server offers it — `ACK <oid> common` means "noted,
 * carry on" and `ACK <oid> ready` means "stop, I can build the pack". Plain
 * `multi_ack`'s `continue` is read the same way even though the capability is
 * never requested: reading it correctly is cheaper than the failure mode of
 * not doing so.
 */
const acknowledged = (lines: ReadonlyArray<string>): boolean =>
  lines.some((line) => {
    if (!line.startsWith("ACK ")) return false;
    const trailer = line.slice(44).trim();
    return trailer === "" || trailer === "ready";
  });

/**
 * The rounds before `done`, and how many haves they got through — the prefix
 * the final request repeats.
 *
 * A round ends the loop when the server signals a base was found: a bare
 * `ACK` from a single-ACK server, `ready` from a `multi_ack_detailed` one.
 * Under `multi_ack_detailed` the per-have `ACK <oid> common` lines keep the
 * loop offering — that is the point of requesting it — and the cap is what
 * bounds the cost against a server that never answers either way.
 */
const negotiate = Effect.fn("Fetch.negotiate")(function* (input: {
  readonly url: string;
  readonly token: string | undefined;
  readonly wants: ReadonlyArray<Oid>;
  readonly haves: ReadonlyArray<Oid>;
  readonly capabilities: ReadonlyArray<string>;
  readonly authorize?: Authorize | undefined;
  readonly shallow: ReadonlyArray<Oid>;
  readonly depth: number | undefined;
}) {
  const { authorize, capabilities, haves, token, url, wants } = input;
  const transport = yield* Transport.current;
  let offered = 0;
  while (offered < haves.length) {
    const next = Math.min(offered + HAVES_PER_ROUND, haves.length);
    const stop = yield* Effect.tryPromise({
      try: async (signal) => {
        const body = await uploadPack(
          url,
          token,
          negotiation({
            wants,
            haves: haves.slice(0, next),
            done: false,
            capabilities,
            shallow: input.shallow,
            depth: input.depth,
          }),
          signal,
          authorize,
          transport,
        );
        const { lines } = await prelude(body);
        return acknowledged(lines);
      },
      catch: (cause) => unreachable(String(cause)),
    });
    offered = next;
    if (stop) break;
  }
  return offered;
});

/**
 * One `want … done` round against upload-pack, the acknowledgments consumed,
 * the pack bytes returned.
 *
 * This is the transport every fetch shares — `fetchRepository` below for its
 * final round, and the server acting as a client (`server/Sync.ts`) for its
 * single-round fetch. It exists as one function because the prelude parsing
 * above is easy to get wrong in exactly one way: reading a single ACK/NAK
 * line where a server that recognised several haves sends several, which
 * feeds the remaining acknowledgments to the pack parser as pack bytes.
 *
 * Boundary changes accompany the body. Callers persist them only after the
 * complete pack is unpacked, before publishing any refs that need them.
 * The caller must consume the returned body within the owning Effect scope.
 */
export const requestPack = Effect.fn("Fetch.requestPack")(function* (input: {
  readonly url: string;
  readonly token?: string | undefined;
  readonly wants: ReadonlyArray<Oid>;
  readonly haves: ReadonlyArray<Oid>;
  readonly depth?: number | undefined;
  readonly shallow?: ReadonlyArray<Oid> | undefined;
  readonly capabilities?: ReadonlyArray<string> | undefined;
  readonly authorize?: Authorize | undefined;
}) {
  const transport = yield* Transport.current;
  const controller = yield* Effect.acquireRelease(
    Effect.sync(() => new AbortController()),
    (controller) => Effect.sync(() => controller.abort()),
  );
  const response = yield* Effect.tryPromise({
    try: async () => {
      const body = await uploadPack(
        input.url,
        input.token,
        // The one place `undefined` becomes "request nothing": callers like
        // `server/Sync.ts` fetch in a single done round and never negotiate
        // capabilities at all.
        negotiation({
          wants: input.wants,
          haves: input.haves,
          done: true,
          depth: input.depth,
          shallow: input.shallow,
          capabilities: input.capabilities ?? [],
        }),
        controller.signal,
        input.authorize,
        transport,
      );
      return await prelude(body);
    },
    catch: (cause) => unreachable(String(cause)),
  });
  return {
    shallow: response.lines
      .filter((line) => line.startsWith("shallow "))
      .map((line) => line.slice(8))
      .filter(isOid),
    unshallow: response.lines
      .filter((line) => line.startsWith("unshallow "))
      .map((line) => line.slice(10))
      .filter(isOid),
    [Symbol.asyncIterator](): AsyncIterator<Uint8Array> {
      const iterator = response.rest[Symbol.asyncIterator]();
      return {
        next: () => iterator.next(),
        return: async () => {
          // Async generators queue `return` behind a pending `next`. Abort
          // first so interruption cannot deadlock waiting for network data.
          controller.abort();
          return iterator.return === undefined
            ? { done: true as const, value: undefined }
            : iterator.return();
        },
      };
    },
  };
});

/** What a fetch needs of a remote, whatever carries it. */
export interface Remote {
  readonly refs: ReadonlyArray<RemoteRef>;
  /** What the remote says `HEAD` points at, when it says. */
  readonly symref: string | null;
  /** The remote's own shallow roots, as its advertisement lists them. */
  readonly shallow: ReadonlyArray<Oid>;
  /** Refs under namespaces the first listing withholds. */
  readonly probe: (
    prefixes: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<RemoteRef>, Invalid | PackCorrupt>;
  /** Negotiate and return the pack, with the boundary changes it implies. */
  readonly pack: (input: {
    readonly wants: ReadonlyArray<Oid>;
    readonly haves: ReadonlyArray<Oid>;
    readonly shallow: ReadonlyArray<Oid>;
    readonly depth: number | undefined;
  }) => Effect.Effect<
    {
      readonly shallow: ReadonlyArray<Oid>;
      readonly unshallow: ReadonlyArray<Oid>;
      readonly bytes: AsyncIterable<Uint8Array>;
    },
    Invalid | PackCorrupt,
    Scope.Scope
  >;
}

/** Smart HTTP: a v0 advertisement, stateless rounds, and v2 `ls-refs` for hidden refs. */
const httpRemote = Effect.fnUntraced(function* (
  url: string,
  token: string | undefined,
  authorize: Authorize | undefined,
) {
  const advertised = yield* advertisement(url, { token, authorize });
  const capabilities = requestedCapabilities(advertised.capabilities);
  const context = yield* Effect.context<never>();
  return {
    refs: advertised.refs,
    symref: symrefHead(advertised.capabilities),
    shallow: advertised.shallow,
    probe: (prefixes) =>
      lsRefsV2(advertised.url, prefixes, advertised.token, authorize).pipe(Effect.provide(context)),
    pack: (input) =>
      Effect.gen(function* () {
        const common = {
          url: advertised.url,
          token: advertised.token,
          wants: input.wants,
          capabilities,
          authorize,
          shallow: input.shallow,
          depth: input.depth,
        };
        const offered = yield* negotiate({ ...common, haves: input.haves });
        const body = yield* requestPack({ ...common, haves: input.haves.slice(0, offered) });
        return { shallow: body.shallow, unshallow: body.unshallow, bytes: body };
      }).pipe(Effect.provide(context)),
  } satisfies Remote;
});

/** SSH: one protocol v2 session for the listing, the probes and the pack. */
const sshRemote = Effect.fnUntraced(function* (
  url: string,
  credentials: Ssh.Credentials | undefined,
) {
  const session = yield* Ssh.open(url, credentials);
  yield* Effect.addFinalizer(() => session.end());
  const listed = yield* session.lsRefs([]);
  const plain = (refs: ReadonlyArray<Ssh.LsRef>) => refs.map(({ oid, name }) => ({ oid, name }));
  return {
    refs: plain(listed),
    symref: listed.find((ref) => ref.name === "HEAD")?.symref ?? null,
    // v2 states shallow roots in the fetch response, not up front.
    shallow: [],
    probe: (prefixes) => session.lsRefs(prefixes).pipe(Effect.map(plain)),
    pack: (input) => session.fetchPack({ ...input, perRound: HAVES_PER_ROUND }),
  } satisfies Remote;
});

/**
 * A remote, open for the scope: smart HTTP for `http(s)://`, protocol v2 over
 * SSH for `ssh://` (which needs `ssh` credentials and a host `SshTransport`).
 */
export const openRemote = (
  url: string,
  options: {
    readonly token?: string | undefined;
    readonly authorize?: Authorize | undefined;
    readonly ssh?: Ssh.Credentials | undefined;
  } = {},
): Effect.Effect<Remote, Invalid | PackCorrupt, Scope.Scope> =>
  Ssh.targetOf(url) === null
    ? httpRemote(url, options.token, options.authorize)
    : sshRemote(url, options.ssh);

/**
 * Fetch everything reachable from the remote's branches (or one `branch`)
 * into the given stores and set the refs. A missing branch fails with
 * `Invalid` on the `branch` field; an unreachable remote on `remote`.
 */
export const fetchRepository = Effect.fn("Fetch.fetchRepository")(function* (options: {
  readonly url: string;
  readonly branch?: string | undefined;
  readonly depth?: number | undefined;
  /** With no branch or refspecs, select the remote's advertised default branch. */
  readonly defaultBranchOnly?: boolean | undefined;
  readonly token?: string | undefined;
  readonly stores: FetchStores;
  /**
   * Which refs to fetch, and what to call them here.
   *
   * Absent keeps the historical behaviour — branches and tags — so a caller
   * that never heard of refspecs is unaffected. A caller that wants
   * `refs/hub/*` or `refs/meta/trust/*` names them, and nothing below this
   * line needs to know what a hub event is.
   */
  readonly refspecs?: ReadonlyArray<Refspec.Refspec> | undefined;
  /** How to answer a `Hub-SSH-v1` challenge; absent, a 401 stays a 401. */
  readonly authorize?: Authorize | undefined;
  /** For an `ssh://` URL: the key to log in with and the host keys to accept. */
  readonly ssh?: Ssh.Credentials | undefined;
}): Effect.fn.Return<
  FetchResult,
  Invalid | PackCorrupt | ObjectNotFound | StorageFailure,
  Scope.Scope
> {
  const { authorize, stores } = options;
  if (options.depth !== undefined && (!Number.isSafeInteger(options.depth) || options.depth < 1)) {
    return yield* new Invalid({ field: "depth", reason: "depth must be a positive safe integer" });
  }
  const remote = yield* openRemote(options.url, {
    token: options.token,
    authorize,
    ssh: options.ssh,
  });
  const head = remote.refs.find((ref) => ref.name === "HEAD")?.oid;
  const named = remote.symref;
  const stated = named !== null && named.startsWith("refs/heads/") ? named.slice(11) : null;
  const chooseDefault =
    options.defaultBranchOnly === true &&
    options.branch === undefined &&
    options.refspecs === undefined;
  let branch = options.branch;
  if (chooseDefault) {
    branch =
      stated ??
      remote.refs
        .find((ref) => ref.name.startsWith("refs/heads/") && ref.oid === head)
        ?.name.slice(11);
    if (branch === undefined && remote.refs.length > 0) {
      return yield* new Invalid({
        field: "branch",
        reason: "remote does not advertise a default branch",
      });
    }
  }

  const specs =
    options.refspecs ??
    (branch === undefined
      ? Refspec.DEFAULT_FETCH
      : [
          {
            force: false,
            source: `refs/heads/${branch}`,
            destination: `refs/heads/${branch}`,
          },
        ]);

  // Refspecs that reach into a namespace the v0 advertisement withholds
  // need a second, explicit ask. Anything already advertised wins, so a ref
  // that appears in both is taken once.
  const hidden = [...new Set(specs.flatMap(Refspec.probes))];
  // Not swallowed: `lsRefsV2` already answers with an empty list for a
  // remote that has no v2 to offer, so a *failure* here is a real one and
  // reporting success without it would be reporting a replication that did
  // not happen.
  const extra = hidden.length === 0 ? [] : yield* remote.probe(hidden);

  const seen = new Set(remote.refs.map((ref) => ref.name));
  const available = [...remote.refs, ...extra.filter((ref) => !seen.has(ref.name))];

  const picked: Array<{
    readonly name: string;
    readonly oid: Oid;
    readonly destination: string;
    readonly force: boolean;
  }> = [];
  for (const ref of available) {
    // `refs/tags/v1^{}` is what an annotated tag *points at*, advertised
    // beside the tag itself. It is a value, not a ref: `^` is not a legal
    // ref name, so writing it is a name no store will accept and no client
    // asked for.
    if (ref.name === "HEAD" || ref.name.endsWith("^{}")) continue;
    for (const spec of specs) {
      const resolved = Refspec.resolve([spec], ref.name);
      if (resolved === null) continue;
      // One update per *destination*, not per source. Two refspecs can name
      // the same local ref from different remote ones, and both updates then
      // go into a single `apply` batch judged against the value the ref held
      // before either — so the store takes both, the second silently wins,
      // and nothing is reported as rejected. Whichever the caller listed
      // first is the one that lands, which is the rule a refspec list already
      // implies.
      if (picked.some((held) => held.destination === resolved.destination)) continue;
      picked.push({
        name: ref.name,
        oid: ref.oid,
        destination: resolved.destination,
        force: resolved.spec.force,
      });
    }
  }
  if (picked.length === 0) {
    if (options.branch !== undefined) {
      return yield* new Invalid({ field: "branch", reason: `remote has no branch '${branch}'` });
    }
    // An unborn HEAD still names the branch for the clone's first commit.
    return { refs: [], rejected: [], defaultBranch: stated ?? undefined };
  }

  const wants = [...new Set(picked.map((ref) => ref.oid))];

  // Empty target, empty offer: the clone case sends `done` straight away
  // rather than a round that could only say "I have nothing".
  const haves = yield* localHaves(stores);
  const shallow = [...(yield* stores.refs.shallow)];

  yield* Effect.scoped(
    Effect.gen(function* () {
      const packBody = yield* remote.pack({ wants, haves, shallow, depth: options.depth });
      yield* Pack.unpack(
        Stream.fromAsyncIterable(packBody.bytes, (cause) => unreachable(String(cause))),
      ).pipe(Effect.provideService(ObjectStoreTag, stores.objects));
      const adopted = yield* neededShallow(remote.shallow).pipe(
        Effect.provide(localRepository(stores)),
      );
      yield* stores.refs.updateShallow({
        add: [...adopted, ...packBody.shallow],
        remove: packBody.unshallow,
      });
    }),
  );

  // A branch this repository already has is only moved when the move keeps
  // its commits: `git fetch` refuses a non-fast-forward without `--force`,
  // and overwriting one here would leave the local commits unreachable for
  // the next `gc` to delete.
  const repository = yield* Effect.provide(Repository, localRepository(stores));
  const updates: RefUpdate[] = [];
  const rejected: Array<{ name: string; oid: Oid }> = [];
  for (const ref of picked) {
    const current = yield* stores.refs.read(ref.destination);
    if (current !== null && current !== ref.oid) {
      // Three rules, because there are three kinds of ref here. A tag is a
      // name that does not move: re-pointing one rewrites what this
      // repository has already published under it. Hub and trust refs only
      // grow, so a move that drops history is refused even when the refspec
      // said `+` — append-only is a property of the namespace, not a
      // preference of whoever wrote the config. A branch moves when the move
      // keeps its commits, or whenever the refspec forces it.
      const appendOnly = Refspec.isAppendOnly(ref.destination);
      const forward = ref.destination.startsWith("refs/tags/")
        ? false
        : ref.force && !appendOnly
          ? true
          : yield* repository
              .isAncestor(current, ref.oid)
              .pipe(Effect.catchTag("ObjectNotFound", () => Effect.succeed(false)));
      if (!forward) {
        rejected.push({ name: ref.destination, oid: ref.oid });
        continue;
      }
    }
    updates.push({ name: ref.destination, value: ref.oid, expected: current, reason: "fetch" });
  }
  const applied = yield* stores.refs.apply(updates);
  const accepted = new Set(applied.filter((result) => result.applied).map((result) => result.name));
  for (const update of updates) {
    if (!accepted.has(update.name) && update.value !== null)
      rejected.push({ name: update.name, oid: update.value });
  }

  // What the remote said, and only then what its oids suggest: a server too
  // old to advertise the symref, or one this client reached through a proxy
  // that dropped the capability line, still gets an answer.
  const guessed = picked
    .find((ref) => ref.name.startsWith("refs/heads/") && ref.oid === head)
    ?.name.slice("refs/heads/".length);
  return {
    refs: updates.filter((update) => accepted.has(update.name)),
    rejected,
    defaultBranch: branch ?? stated ?? guessed,
  };
}, Effect.scoped);
