/**
 * Git smart-HTTP endpoints.
 *
 * Web `Request` in, web `Response` out, `Repository` the only requirement —
 * no store, no platform type reaches a handler, so the same functions serve
 * from a Durable Object and from `node:http`. Protocol v0, stateless-rpc, as
 * the smart-HTTP transport defines it:
 *
 *   GET  …/info/refs?service=git-{upload,receive}-pack   advertisement
 *   POST …/git-upload-pack                               wants/haves -> pack
 *   POST …/git-receive-pack                              commands + pack -> report
 *
 * Upload-pack itself — the request reader, negotiation and the pack response
 * — is `UploadPack.ts`, which the published package exports and which knows
 * nothing of this application. What this module adds to it is what only the
 * application knows: the host's request budgets, the absences a redaction
 * tombstone accounts for, and what an inbox submitter may be shown.
 */
import { concatBytes as concat } from "../git/Format.ts";
import { Effect, Option, Schema, Stream } from "effect";

import { type GitError, Invalid, PackCorrupt, RequestLimitExceeded } from "../git/Error.ts";
import * as RequestBody from "./RequestBody.ts";
import * as RequestLimits from "./RequestLimits.ts";
import { ImportBudget } from "../git/Pack.ts";
import { bandChunks, FLUSH, pkt, PktReader } from "../git/Pkt.ts";
import { type ReceiveResult, Repository } from "../git/Repository.ts";
import * as Refspec from "../git/Refspec.ts";
import * as Auth from "./Auth.ts";
import * as Policy from "./Policy.ts";
import * as Shallow from "./Shallow.ts";
import * as UploadPack from "./UploadPack.ts";
import * as Redaction from "../hub/Redaction.ts";
import { checkRefAddress, checkRefName, isOid, type Oid, type RefUpdate } from "../git/Store.ts";

const decoder = new TextDecoder();

const ZERO_OID = "0".repeat(40);
const { AGENT, headers } = UploadPack;

/**
 * The most pack an unauthenticated inbox submission may persist.
 *
 * Generous for the thing an inbox is for — a patch series, with whatever
 * history it needs to apply. Member pushes have the separately configurable
 * aggregate receive budget; anonymous proposals keep this stricter ceiling.
 */
const MAX_INBOX_PACK = 32 * 1024 * 1024;

const corrupt = (reason: string) => new PackCorrupt({ reason });

/**
 * What a tombstone covers *and this repository no longer holds*.
 *
 * The exclusion `gc` takes says "stop protecting this"; the one a fetch takes
 * says "this is not here, walk past it". They are not the same set, because
 * git dedupes by content: a redacted payload can be the very object a branch's
 * tree names, and `gc` keeps that one. Handing the whole set to a fetch then
 * dropped an object the pack genuinely needs, and the client rebuilt a tree
 * pointing at nothing.
 */
const missing = Redaction.absent;

/** What this application adds to every upload-pack request. */
const uploadOptions = Effect.gen(function* () {
  const limits = yield* RequestLimits.current;
  const repository = yield* Repository;
  // On a fork borrowing from alternates, restrict wants to advertised tips so
  // the fork cannot be queried for arbitrary parent objects by OID.
  const isFork = yield* repository.hasAlternates.pipe(Effect.orElseSucceed(() => false));
  const options: UploadPack.Options = isFork
    ? { limits, absent: missing(), wants: "tips" }
    : { limits, absent: missing() };
  return options;
});

/**
 * The objects a fetch needs, computed strictly and retried once.
 *
 * A redacted payload is absent by design while the tree naming it survives, so
 * a strict closure fails the moment anything has been redacted — and computing
 * "which absences a tombstone accounts for" up front would fold the trust log
 * and walk every pull request on *every* fetch. `UploadPack.plan` asks only
 * when a walk actually hits a missing object; this is that, with the
 * tombstones' answer and the host's graph budget supplied.
 */
export const planFor = Effect.fn("Protocol.planFor")(function* (request: {
  readonly wants: ReadonlyArray<Oid>;
  readonly haves: ReadonlyArray<Oid>;
  readonly clientShallow: ReadonlyArray<Oid>;
  readonly depth: number | undefined;
  readonly since: Date | undefined;
  readonly notRefs: ReadonlyArray<string>;
}) {
  return yield* UploadPack.plan(request, yield* uploadOptions);
});

/** A text pkt-line, the conventional trailing newline stripped. */
const text = (payload: Uint8Array): string => {
  const decoded = decoder.decode(payload);
  return decoded.endsWith("\n") ? decoded.slice(0, -1) : decoded;
};

/** `GET /info/refs?service=…` — refs, capabilities on the first line. */
export const advertise = Effect.fn("Protocol.advertise")(function* (
  service: "git-upload-pack" | "git-receive-pack",
) {
  // An inbox submitter is told the repository's identity and nothing else.
  // They authenticate before any membership exists, so the receive-pack
  // advertisement — which is exempt from `hiddenFromAdvertisement`, because
  // a *writer* needs old-oids to make a stale push detectable — was handing
  // every branch, hub ref and trust ref of a private repository to anyone
  // who set the header. The one transition they may make creates a ref that
  // does not exist yet, so there is no old-oid here for them to need.
  const requester = yield* Effect.serviceOption(Auth.Requester);
  const stranger = Auth.inboxOnly(Option.getOrElse(requester, () => Auth.anonymous));
  const visible = (name: string) => !stranger || name === Refspec.TRUST_GENESIS;

  if (service === "git-upload-pack") return yield* UploadPack.advertise(0, { visible });

  // Nothing is hidden from a writer. A client pushing has to know what it is
  // replacing — receive-pack's old-oid is how a stale push is caught — so
  // hiding hub refs here would make each one writable exactly once and then
  // never again.
  const repository = yield* Repository;
  const refs = (yield* repository.refs).filter(([name]) => visible(name));
  return UploadPack.advertisement({
    service,
    capabilities: `report-status delete-refs atomic side-band-64k ${AGENT}`,
    lines: refs.map(([name, oid]) => `${oid} ${name}`),
    shallow: stranger ? new Set() : yield* repository.shallow,
  });
});

const step = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({
    try: run,
    catch: (cause) =>
      Schema.is(PackCorrupt)(cause) ||
      Schema.is(Invalid)(cause) ||
      Schema.is(RequestLimitExceeded)(cause)
        ? cause
        : corrupt(cause instanceof Error ? cause.message : JSON.stringify(cause)),
  });

/** `POST /git-upload-pack` — wants and haves in, ACK/NAK and a pack out. */
export const uploadPack = Effect.fn("Protocol.uploadPack")(function* (request: Request) {
  return yield* UploadPack.serve(request, yield* uploadOptions);
});

const report = (results: ReadonlyArray<ReceiveResult>, unpacked: string): Uint8Array<ArrayBuffer> =>
  concat([
    pkt(`unpack ${unpacked}\n`),
    ...results.map((result) =>
      pkt(result.ok ? `ok ${result.ref}\n` : `ng ${result.ref} ${result.reason ?? "failed"}\n`),
    ),
    FLUSH,
  ]);

/** `POST /git-receive-pack` — ref commands and a pack in, report-status out. */
export const receivePack = Effect.fn("Protocol.receivePack")(function* (request: Request) {
  const repository = yield* Repository;
  const who = Option.getOrElse(yield* Effect.serviceOption(Auth.Requester), () => Auth.anonymous);
  const limits = yield* RequestLimits.current;
  const input = yield* RequestBody.open(request, limits.receiveBytes, "receive-pack bytes", true);
  const reader = new PktReader(input);

  const updates: RefUpdate[] = [];
  const clientShallow: Oid[] = [];
  /** Commands refused by name, reported per-ref rather than as a failure. */
  const refused: ReceiveResult[] = [];
  let atomic = false;
  let sideband = false;
  let first = true;
  let commands = 0;
  let commandBytes = 0;
  let flushed = false;

  yield* step(async () => {
    for (;;) {
      const item = await reader.next();
      if (item === "flush") {
        flushed = true;
        return;
      }
      if (item === "eof" || item === "delim" || item === "end") return;
      if (++commands > limits.receiveCommands) {
        throw new RequestLimitExceeded({
          budget: "receive commands",
          limit: limits.receiveCommands,
        });
      }
      commandBytes += item.byteLength + 4;
      if (commandBytes > limits.receiveCommandBytes) {
        throw new RequestLimitExceeded({
          budget: "receive command bytes",
          limit: limits.receiveCommandBytes,
        });
      }
      const line = text(item);

      // Shallow declarations precede the first command and do not consume
      // its capability slot. They describe the sender, not new receiver roots.
      if (first && line.startsWith("shallow ")) {
        const oid = line.slice(8);
        if (!isOid(oid))
          throw new Invalid({ field: "receive-pack", reason: "invalid shallow boundary" });
        clientShallow.push(oid);
        continue;
      }
      let command = line;
      if (first) {
        const nul = line.indexOf("\0");
        if (nul !== -1) {
          command = line.slice(0, nul);
          const caps = line.slice(nul + 1).split(" ");
          atomic = caps.includes("atomic");
          sideband = caps.includes("side-band-64k");
        }
        first = false;
      }

      const old = command.slice(0, 40);
      const next = command.slice(41, 81);
      const name = command.slice(82);
      // The all-zero id is checked first: it is forty hex digits too, but it
      // means "no object" — `null` on the update — rather than naming one.
      const expected = old === ZERO_OID ? null : isOid(old) ? old : undefined;
      const value = next === ZERO_OID ? null : isOid(next) ? next : undefined;
      if (expected === undefined || value === undefined || name.length === 0) {
        throw new Invalid({ field: "receive-pack", reason: `malformed command '${command}'` });
      }
      // A name the stores would refuse is reported the way git reports it —
      // `ng <ref> funny refname`, the rest of the push applied — because
      // failing the request instead would silently drop the good commands.
      // A delete is held only to the addressing rules, so a ref written
      // under a laxer version can still be removed.
      const problem = next === ZERO_OID ? checkRefAddress(name) : checkRefName(name);
      if (problem !== null) {
        refused.push({
          ref: name,
          from: expected,
          to: null,
          ok: false,
          reason: `funny refname: ${problem}`,
        });
        continue;
      }

      updates.push({ name, value, expected, reason: "push" });
    }
  });

  // Two commands for one ref would each be judged against the value before
  // the push and each applied, the second silently winning while both were
  // reported `ok`. git refuses every command naming such a ref, and so does
  // this: neither can be said to have been what the client meant.
  const named = new Map<string, number>();
  for (const update of updates) named.set(update.name, (named.get(update.name) ?? 0) + 1);
  const duplicated = (update: RefUpdate) => named.get(update.name)! > 1;
  for (const update of updates.filter(duplicated)) {
    refused.push({
      ref: update.name,
      from: update.expected ?? null,
      to: null,
      ok: false,
      reason: "multiple updates for ref not allowed",
    });
  }
  updates.splice(0, updates.length, ...updates.filter((update) => !duplicated(update)));

  /**
   * Read the pack the client is sending and throw it away.
   *
   * A response written while the client is still streaming its body leaves
   * that body unconsumed, and the connection is torn down rather than
   * finished — so the client sees "the remote end hung up unexpectedly"
   * instead of the report explaining which ref was refused.
   */
  const drain = step(async () => {
    for await (const _ of reader.rest()) {
      // The bytes are not wanted; finishing the request is.
    }
  });

  if (updates.length === 0 && refused.length === 0) {
    const trailing = yield* step(async () => {
      for await (const chunk of reader.rest()) if (chunk.byteLength > 0) return true;
      return false;
    });
    // Stock Git probes authentication with a flush-only POST before sending
    // a pack larger than http.postBuffer as a chunked request. There is no
    // ref mutation and no status report for this successful empty exchange.
    if (flushed && commands === 0 && !trailing)
      return new Response(null, { headers: headers("application/x-git-receive-pack-result") });
    return yield* new Invalid({ field: "receive-pack", reason: "no commands" });
  }

  const respond = (applied: ReadonlyArray<ReceiveResult>, unpacked: string) => {
    // The refused commands ride along in the same report, so a client sees
    // one `ng` per bad ref beside the `ok`s for everything that worked.
    const status = report([...applied, ...refused], unpacked);
    // A client that asked for side-band expects the report on band 1, and
    // a flush to close the stream; sending it raw would desynchronise it.
    const payload = sideband ? concat([...bandChunks(status), FLUSH]) : status;
    return new Response(payload, {
      headers: headers("application/x-git-receive-pack-result"),
    });
  };
  /**
   * One `ng` per ref, for a failure that took the whole push down.
   *
   * Takes the commands it is reporting on rather than reading `updates`,
   * because after the policy gate those two lists differ: `refused` already
   * carries an `ng` for every ref the gate declined, so reporting the client's
   * full list again emitted two `ng` lines for the same ref — and a status
   * line for a ref that was never submitted to the store at all.
   */
  const allFailed = (
    commands: ReadonlyArray<RefUpdate>,
    reason: string,
  ): ReadonlyArray<ReceiveResult> =>
    commands
      // And never a ref `refused` already carries: `respond` concatenates
      // the two, so a command refused before this point would otherwise get
      // an `ng` line here as well — twice, with two different reasons.
      .filter((update) => !refused.some((entry) => entry.ref === update.name))
      .map((update) => ({
        ref: update.name,
        from: update.expected ?? null,
        to: null,
        ok: false,
        reason,
      }));

  // The envelope binds *every* command, delete or not, and checking it needs
  // nothing from the pack — so it is asked with the other refusals that need
  // nothing from it. Left to `gate`, a push naming refs the signed request
  // never covered had its whole pack unpacked and persisted first.
  //
  // Recorded here rather than after the atomic and drain handling below,
  // because those are what every refusal in this function shares: an atomic
  // batch with one uncovered ref applies none of it, and a body sent for
  // commands now all refused still has to be read before the report can
  // reach the client.
  const uncovered = new Set<string>();
  // Not swallowed. Every other gate in this function fails closed, and this
  // one decides whether a signed request covers the commands sent under it —
  // so reading a failure as "all of them" is the one answer it must never
  // give by accident.
  for (const entry of yield* Policy.uncovered(updates)) {
    const command = updates.find((update) => update.name === entry.ref);
    uncovered.add(entry.ref);
    refused.push({
      ref: entry.ref,
      from: command?.expected ?? null,
      to: command?.value ?? null,
      ok: false,
      reason: entry.reason,
    });
  }

  // An atomic push is all-or-nothing, and a refused name is part of the all:
  // applying the rest would be exactly what the capability promises not to.
  if (refused.length > 0 && (atomic || updates.length === 0)) {
    yield* drain;
    // The reason a *clean* ref failed is that the batch was atomic, and not
    // whatever the first refusal happened to say. Borrowed, the report told
    // a client that `refs/heads/main` had a funny refname — an accusation
    // about a name that is fine, and the one line they have to debug from.
    return respond(allFailed(updates, "atomic push refused: another command was refused"), "ok");
  }

  // A refused command may have had a pack behind it even when every command
  // this server accepted was a delete: the client sends one body, and the
  // report only reaches it if that body is read first.
  if (refused.length > 0 && !updates.some((update) => update.value !== null)) {
    yield* drain;
  }

  // What can be judged before the body is read, is. The full rules need the
  // objects — a fast-forward cannot be told from a force push until the pack
  // is unpacked, so `Policy.gate` has to run after — but a credential scoped
  // to *delete* a branch is not one that may create or move one, and the
  // guard charges receive-pack either. Left entirely to the gate, such a
  // caller had their whole pack persisted before being refused, which is the
  // object half of the write the refusal is about.
  //
  // Only the commands it is about, though. Refusing the batch took the
  // *delete* down with the create in a mixed push, and the delete is the one
  // thing this principal was entitled to do — `Policy.gate` would have
  // refused the create alone.
  const writes = updates.filter((update) => update.value !== null && !uncovered.has(update.name));
  const refusal =
    writes.length === 0
      ? null
      : yield* Policy.mayWrite("source.push", writes).pipe(
          Effect.orElseSucceed(() => "the repository's policy could not be evaluated"),
        );
  // The body only ever gets read by the object phase below, and that runs
  // only when there is a write left to unpack for. Every other way out of
  // here has to read it first, or the report is written while the pack is
  // still arriving and the client sees a hung-up connection instead: a
  // refusal, an atomic batch, and — the case this used to miss — a push
  // whose creates were all refused but whose deletes were not, where
  // `writes` is empty and nothing downstream would have touched the stream.
  if (updates.some((update) => update.value !== null) && (refusal !== null || writes.length === 0))
    yield* drain;

  if (refusal !== null) {
    if (atomic) return respond(allFailed(updates, refusal), "ok");
    for (const update of writes) {
      refused.push({
        ref: update.name,
        from: update.expected ?? null,
        to: update.value,
        ok: false,
        reason: refusal,
      });
    }
  }
  let allowed = (refusal === null ? updates : updates.filter((u) => u.value === null)).filter(
    (update) => !uncovered.has(update.name),
  );

  // Anonymous inbox submissions are limited to a single proposal ref and no
  // shallow declarations, checked before reading the pack body.
  if (Auth.inboxOnly(who)) {
    if (updates.length > 1) {
      return respond(
        allFailed(updates, "inbox submissions may create at most one proposal ref"),
        "ok",
      );
    }
    if (clientShallow.length > 0) {
      return respond(allFailed(updates, "shallow update not allowed"), "ok");
    }
  }

  const shallowRefusals =
    clientShallow.length === 0 || writes.length === 0 || refusal !== null
      ? null
      : yield* Shallow.prepare(clientShallow);

  // The object phase. A pack arrives whenever any command creates or moves
  // a ref; a delete-only push sends none, and a push whose creates were all
  // refused above has already had its body drained.
  if (refusal === null && writes.length > 0) {
    const body = Stream.fromAsyncIterable(reader.rest(), (cause) =>
      corrupt(
        Schema.is(RequestLimitExceeded)(cause)
          ? `${cause.budget} exceeds ${cause.limit}`
          : String(cause),
      ),
    );
    // An inbox proposal is a patch someone is offering, and it arrives from a
    // caller who has proved nothing. Every other writer is a member the trust
    // log names, but the aggregate host budget applies to all writers. An
    // inbox gets this additional lower bound. Counted as it
    // streams, because the length a client *declares* is not what it sends.
    let received = 0;
    const bounded = Auth.inboxOnly(who)
      ? body.pipe(
          Stream.mapEffect((chunk: Uint8Array) => {
            received += chunk.length;
            return received > MAX_INBOX_PACK
              ? Effect.fail(
                  corrupt(`an inbox proposal may not exceed ${MAX_INBOX_PACK} bytes of pack`),
                )
              : Effect.succeed(chunk);
          }),
        )
      : body;
    const unpacked = yield* repository.unpack(bounded).pipe(
      Effect.provideService(ImportBudget, {
        objects: Auth.inboxOnly(who)
          ? Math.min(limits.receiveObjects, 1_024)
          : limits.receiveObjects,
        expandedBytes: Auth.inboxOnly(who)
          ? Math.min(limits.receiveExpandedBytes, 16 * 1024 * 1024)
          : limits.receiveExpandedBytes,
      }),
      Effect.as(null),
      Effect.catch((error) => Effect.succeed(error)),
    );
    if (unpacked !== null) {
      const reason = Schema.is(PackCorrupt)(unpacked) ? unpacked.reason : unpacked._tag;
      // Refuse immediately. Draining here lets a sender hold the repository
      // gate after its pack has already failed. The request scope cancels
      // the remaining input before returning the report.
      return respond(allFailed(updates, "unpacker error"), reason);
    }

    // Verify object connectivity for each new tip (tip exists, and if it is a
    // commit or tag, its tree/target and immediate references exist) so a
    // contributor cannot publish a commit with missing trees or blobs that
    // breaks clones for everyone.
    const checkConnectivity = Effect.fn("Protocol.checkConnectivity")(function* (tip: Oid) {
      if (!(yield* repository.contains(tip))) return false;
      const shallowSet = yield* repository.shallow;
      const seen = new Set<Oid>();
      const stack: Oid[] = [tip];
      let budget = 20_000;
      while (stack.length > 0 && budget-- > 0) {
        const oid = stack.pop()!;
        if (seen.has(oid)) continue;
        seen.add(oid);
        const obj = yield* repository
          .readObject(oid)
          .pipe(Effect.catchTag("ObjectNotFound", () => Effect.succeed(null)));
        if (obj === null) return false;
        if (obj.type === "commit") {
          const parsed = yield* repository
            .readCommit(oid)
            .pipe(Effect.catchTag("ObjectNotFound", () => Effect.succeed(null)));
          if (parsed === null) return false;
          if (!seen.has(parsed.tree)) stack.push(parsed.tree);
          if (!shallowSet.has(oid)) {
            for (const p of parsed.parents) {
              if (!seen.has(p) && !(yield* repository.contains(p))) return false;
            }
          }
        } else if (obj.type === "tree") {
          const entries = yield* repository
            .readTree(oid)
            .pipe(Effect.catchTag("ObjectNotFound", () => Effect.succeed(null)));
          if (entries === null) return false;
          for (const entry of entries) {
            if (entry.mode === "160000" || entry.mode === "0160000") continue;
            if (entry.mode === "40000" || entry.mode === "040000") {
              if (!seen.has(entry.oid)) stack.push(entry.oid);
            } else if (!(yield* repository.contains(entry.oid))) {
              return false;
            }
          }
        } else if (obj.type === "tag") {
          const parsed = yield* repository
            .readTag(oid)
            .pipe(Effect.catchTag("ObjectNotFound", () => Effect.succeed(null)));
          if (parsed === null) return false;
          if (!seen.has(parsed.object)) stack.push(parsed.object);
        }
      }
      return true;
    });

    for (const update of allowed) {
      if (update.value !== null && !(yield* checkConnectivity(update.value))) {
        yield* drain;
        return respond(allFailed(updates, "missing necessary objects"), "ok");
      }
    }
  }

  if (shallowRefusals !== null) {
    const needsBoundary = yield* shallowRefusals(allowed);
    if (atomic && needsBoundary.size > 0) {
      return respond(allFailed(updates, "shallow update not allowed"), "ok");
    }
    for (const update of allowed) {
      if (needsBoundary.has(update.name))
        refused.push({
          ref: update.name,
          from: update.expected ?? null,
          to: null,
          ok: false,
          reason: "shallow update not allowed",
        });
    }
    allowed = allowed.filter((update) => !needsBoundary.has(update.name));
  }

  // Every mutable ref update converges here. The guard has already said who
  // the requester is; this is where what they may do meets what the branch
  // requires, and the compare-and-swap that carries the verdict is applied
  // with it rather than after it.
  const judged = yield* Policy.gate(allowed, atomic);
  if (atomic && judged.refused.length > 0) {
    // The client's whole list, not `judged.updates`: an atomic batch with a
    // refusal in it has *no* allowed updates, so reporting on those produces
    // no `ng` lines at all — a push refused in complete silence. Atomic means
    // every command failed, and the report has to say so for each of them.
    //
    // Each with its *own* reason where the gate gave it one. Stamping the
    // first refusal onto all of them told a user their clean ref had failed
    // for something that was never about it — and threw away every other
    // refusal's reason, which on a batch refused for two different things is
    // the half they needed. A ref the gate did not decline failed because
    // the batch did, and says so.
    const own = new Map(judged.refused.map((entry) => [entry.ref, entry.reason]));
    const together = `atomic push refused: ${judged.refused[0]!.reason}`;
    return respond(
      updates
        .filter((update) => !refused.some((entry) => entry.ref === update.name))
        .map((update) => ({
          ref: update.name,
          from: update.expected ?? null,
          to: null,
          ok: false,
          reason: own.get(update.name) ?? together,
        })),
      "ok",
    );
  }
  // Non-atomic: the refusals ride back in the same report as the `ok`s, so a
  // client is told which refs the policy declined and why, rather than
  // seeing them silently missing from the answer.
  for (const entry of judged.refused) {
    const command = updates.find((update) => update.name === entry.ref);
    refused.push({
      ref: entry.ref,
      from: command?.expected ?? null,
      to: command?.value ?? null,
      ok: false,
      reason: entry.reason,
    });
  }

  // Do not invoke `repository.receive` (and its post-receive hooks such as
  // wake) when every command in the push was refused.
  const results =
    judged.updates.length === 0
      ? []
      : yield* repository.receive(judged.updates, { atomic }).pipe(
          Effect.catchTags({
            HookRejected: (error) => Effect.succeed(allFailed(judged.updates, error.message)),
            Invalid: (error) => Effect.succeed(allFailed(judged.updates, error.reason)),
            // No `StorageFailure` catch: the stores report a ref they could not
            // write as an unapplied result carrying its own reason, which comes
            // through as `ng <ref> cannot lock ref` below. What is left here is a
            // backend that is down — and answering that with 200 and a per-ref
            // conflict would tell the client to retry forever and hide the outage
            // from whoever is watching the status codes.
          }),
        );

  return respond(results, "ok");
}, Effect.scoped);

/**
 * Route a request whose repository is already resolved — the caller scoped
 * the `Repository` layer, so the path prefix in front of these suffixes is
 * its business. `null` means "not a protocol request", which
 * `server/Router.ts` answers 404.
 */
export const handle = (request: Request): Effect.Effect<Response | null, GitError, Repository> =>
  Effect.suspend(() => {
    const url = new URL(request.url);
    const segments = url.pathname.split("/").filter((segment) => segment !== "");
    const last = segments.at(-1);

    if (request.method === "GET" && last === "refs" && segments.at(-2) === "info") {
      const service = url.searchParams.get("service");
      if (service === "git-upload-pack" || service === "git-receive-pack") {
        // v2 advertises capabilities and no refs; the refs come from
        // `ls-refs`, which is the saving the version exists for.
        if (service === "git-upload-pack" && UploadPack.versionOf(request) === 2) {
          return UploadPack.advertise(2);
        }
        return advertise(service);
      }
      // The dumb protocol is not served here.
      return Effect.succeed(null);
    }
    if (request.method === "POST" && last === "git-upload-pack") return uploadPack(request);
    if (request.method === "POST" && last === "git-receive-pack") return receivePack(request);
    return Effect.succeed(null);
  });
