/**
 * Authentication: proof of an SSH private key, and nothing minted by a server.
 *
 * The model this replaces issued HMAC tokens from a shared secret, which made
 * the server the source of repository authority — lose the secret and you lose
 * the repository; move the repository and the tokens mean nothing. Here
 * authority comes from the trust graph, and a request's job is only to prove
 * which key is making it.
 *
 * Two paths, because two kinds of client exist and both have to work:
 *
 *   - **native** (`Hub-SSH-v1`): the client signs an envelope naming this
 *     repository, this operation and these ref commands, with a server nonce
 *     and an expiry. Nothing replays: not to another repository, not to
 *     another operation, not twice.
 *   - **delegated** (`hub1.`): a member signs a short-lived capability
 *     attestation, and stock `git` presents it as a Basic password. It is
 *     verified against the trust graph like anything else — no server secret,
 *     no registry, no revocation list beyond membership itself. Stock `git`
 *     cannot do challenge-response over smart HTTP, and refusing to serve it
 *     would make every ordinary `git clone` fail.
 *
 * A delegated credential can never exceed what its issuer holds, and revoking
 * the issuer revokes every credential they minted. Within its lifetime it *is*
 * a bearer credential; the short expiry and the capability scoping are the
 * containment, and that is stated rather than hidden.
 *
 * The envelope signs the **ref command list**, not the request body. A push
 * body is a pack that streams, and hashing it before sending would make every
 * client buffer an entire repository to authenticate. It does not need to: each
 * command names the exact new oid, and the pack is checked against those oids
 * on the way in, so the body is bound transitively by content addressing.
 */
import { Context, Effect, Layer, Option, Result, Schema } from "effect";

import {
  type Fingerprint,
  fingerprint,
  NAMESPACE,
  parsePrivateKey,
  type PrivateKey,
  sign,
  verify,
} from "../crypto/SshSignature.ts";
import { Invalid } from "../git/Error.ts";
import { Repository } from "../git/Repository.ts";
import { type Oid, storageOf } from "../git/Store.ts";
import { type Genesis, readGenesis, type RepoId } from "../trust/Genesis.ts";
import { LOG_REF } from "../trust/Log.ts";
import type { ResolvedIdentity } from "../trust/Principal.ts";
import { type Member, project, type Projection } from "../trust/Projection.ts";
import { CAPABILITIES, permits } from "../trust/Certificate.ts";
import * as Verify from "../trust/Verify.ts";

const encoder = new TextEncoder();
const decoder = new TextDecoder();

// -- what an operation costs ---------------------------------------------------

/**
 * The capability a request needs before anything else is checked.
 *
 * Receive-pack is charged a write from the advertisement on, because a client
 * that cannot write has no business learning the ref layout through the push
 * endpoint. Which write it is — whether a *particular* push also needs
 * `source.force-push`, or is a deletion needing `source.delete` — is a question
 * about its commands, and it belongs to the policy boundary, which can see
 * them. So the guard asks for `source.push` *or* `source.delete`: charging
 * `source.push` alone made `source.delete` unusable as a standalone
 * capability, refusing at the door the very holder the policy boundary was
 * written to admit.
 */
const WRITE = ["source.push", "source.delete"];
/** Pre-auth receive-pack access; policy permits only a quarantine create. */
export const INBOX_SUBMIT = "quarantine.submit";

/** What an SSH exec of a git service needs; the same charge as its HTTP endpoint. */
export const serviceCapability = (
  service: "git-upload-pack" | "git-receive-pack",
): ReadonlyArray<string> => (service === "git-receive-pack" ? WRITE : READ);

export const requiredCapability = (request: Request): ReadonlyArray<string> => {
  const url = new URL(request.url);
  const last = url.pathname.split("/").at(-1);

  const inbox = request.headers.get("git-inbox") === "1";
  if (last === "git-receive-pack") return inbox ? [...WRITE, INBOX_SUBMIT] : WRITE;
  if (last === "refs" && url.searchParams.get("service") === "git-receive-pack") {
    return inbox ? [...WRITE, INBOX_SUBMIT] : WRITE;
  }
  if (last === "git-upload-pack") return READ;
  // The LFS batch endpoint negotiates downloads as well as uploads, so method
  // alone would lock a reader out of cloning any repository that uses LFS. The
  // upload it hands back is a separate PUT, and that one is charged as a write.
  if (last === "batch" && url.pathname.includes("/info/lfs/")) return READ;
  // POST is not the same thing as "writes". These take a body because their
  // inputs do not fit in a URL, and they change nothing — charging them a
  // write locks a reader out of `diff` and `grep`, and makes an otherwise
  // public repository refuse them anonymously.
  //
  // The method is checked as well as the name, and that is not belt-and-braces:
  // a URL's last segment is also a *resource name*, so `DELETE /remotes/log`
  // and `DELETE /webhooks/log` end in one of these words while being deletions.
  // Matching on the word alone charged them `repo.read`, and neither endpoint
  // has a policy gate behind it to catch what got through.
  if (request.method === "POST" && last !== undefined && READ_ONLY_POSTS.has(last)) {
    return READ;
  }
  return request.method === "GET" || request.method === "HEAD" ? READ : WRITE;
};

const READ = ["repo.read"];

/** Whether a request asked for nothing more than to read. */
const readOnly = (capabilities: ReadonlyArray<string>): boolean =>
  capabilities.length === 1 && capabilities[0] === "repo.read";

/**
 * POST endpoints that read and never write.
 *
 * `history` and `log` are GET endpoints and so are not here: the last line
 * already charges a GET `repo.read`, and naming them would only widen the set
 * of words a future DELETE route could collide with.
 *
 * `fsck` is not here either, and that is about cost rather than mutation. It
 * changes nothing, but it reads *every object in the store* — not one
 * revision's tree, which is what bounds `diff` and `grep`, and not one
 * history, which is what bounds `bisect`. Charged `repo.read`, it was
 * anonymously reachable on exactly the repositories that most want to be
 * readable — an open-source repository whose members hold no read capability,
 * or one with no genesis at all — and drivable in a loop. What it costs is a
 * maintenance operation, so it is charged like one.
 */
const READ_ONLY_POSTS = new Set(["diff", "grep", "bisect"]);

// -- nonces ---------------------------------------------------------------------

/**
 * Server-issued, single-use nonces.
 *
 * Single use is what stops a captured envelope being replayed inside its own
 * lifetime. The store only has to remember a nonce until it expires, so it
 * stays small however long the server runs.
 *
 * A server that forgets a nonce — an evicted Durable Object, a restart —
 * rejects the request that carried it and the client asks for another. That is
 * a retry, not a failure mode worth persisting through.
 */
export class Nonces extends Context.Service<
  Nonces,
  {
    readonly issue: (ttlSeconds: number) => Effect.Effect<string>;
    /** `true` the first time; `false` for an unknown, spent or expired nonce. */
    readonly consume: (nonce: string) => Effect.Effect<boolean>;
  }
>()("server/Nonces") {}

/**
 * A ceiling on the spent set.
 *
 * Reached only by genuinely authenticated requests, and the ceiling *refuses*
 * rather than evicting. Evicting the oldest looks harmless — one client's
 * retry — but the record it drops is the one saying a nonce has been used,
 * and dropping that re-opens the replay window the record exists to close,
 * inside the nonce's own lifetime. Refusing fails the request closed
 * instead, and every entry falls out on its own within the lifetime it was
 * issued for, so the ceiling is really a rate: this many authenticated
 * requests per nonce lifetime.
 */
const CAPACITY = 65_536;

export const nonceStore = (capacity = CAPACITY): Nonces["Service"] => {
  /**
   * Nonces that have been *spent*, until they would have expired anyway.
   *
   * Issuance writes nothing. Every 401 issues a nonce, and 401s are what
   * unauthenticated traffic produces — so a store that remembered every issued
   * one could be turned over at will by noise, evicting the challenges honest
   * clients were about to answer and starving native authentication host-wide.
   * A nonce carries its own expiry and a tag only this store can make, so
   * "did I issue this, and is it still good?" needs no memory; only "has it
   * been used already?" does, and an entry lands here only after a signature
   * has already been verified against it.
   */
  const spent = new Map<string, number>();

  /**
   * The tag that makes a nonce self-certifying.
   *
   * Random per store and never leaves it, so a nonce cannot be forged; and
   * because it is per store, a restart invalidates outstanding challenges,
   * which is the retry the service already documents.
   */
  const secret = crypto.getRandomValues(new Uint8Array(32));
  // Imported on first use, not here. A promise created at construction with no
  // handler until the first challenge is an unhandled rejection if the import
  // fails — which takes the host down at start-up, before it has served
  // anything, for a key it may never need.
  let key: Promise<CryptoKey> | null = null;

  const tag = async (body: string): Promise<string> => {
    // A *rejected* promise is not cached. Kept, one transient import failure
    // would be replayed for the life of the host — and these methods declare
    // no error channel, so it arrives as a defect and every later request
    // becomes a 500 rather than the 401 the caller should have got.
    key ??= crypto.subtle
      .importKey("raw", secret.slice().buffer, { name: "HMAC", hash: "SHA-256" }, false, ["sign"])
      .catch(() => {
        key = null;
        throw new Error("the nonce store could not import its signing key");
      });
    const mac = await crypto.subtle.sign("HMAC", await key, encoder.encode(body));
    return [...new Uint8Array(mac)].map((byte) => byte.toString(16).padStart(2, "0")).join("");
  };

  /** Drops what has expired, and nothing else. */
  const prune = (now: number) => {
    for (const [nonce, expiry] of spent) if (expiry <= now) spent.delete(nonce);
  };

  return Nonces.of({
    issue: (ttlSeconds) =>
      Effect.promise(async () => {
        const body = `${Date.now() + ttlSeconds * 1000}.${crypto.randomUUID()}`;
        return `${body}.${await tag(body)}`;
      }),
    consume: (nonce) =>
      Effect.promise(async () => {
        const cut = nonce.lastIndexOf(".");
        if (cut <= 0) return false;
        const body = nonce.slice(0, cut);
        // Constant-time is not the property that matters here: forging the tag
        // needs the secret, and a wrong one is rejected whatever the timing
        // tells the caller about how wrong it was.
        if (nonce.slice(cut + 1) !== (await tag(body))) return false;

        const expiry = Number(body.slice(0, body.indexOf(".")));
        const now = Date.now();
        if (!Number.isFinite(expiry) || expiry <= now) return false;

        prune(now);
        if (spent.has(nonce) || spent.size >= capacity) return false;
        spent.set(nonce, expiry);
        return true;
      }),
  });
};

/**
 * A store and the layer carrying it.
 *
 * A function returning a Layer, which normally is redundant — a Layer is
 * already lazy — and here is the point: each call makes a *distinct* store, so
 * a host gets one for its lifetime rather than sharing one with every other
 * host in the isolate. `Layer.succeed` over a value built here is what makes
 * the store outlive the provide; `Layer.sync` would rebuild it per request and
 * no challenge could ever be answered.
 */
export const noncesInMemory = (capacity = CAPACITY): Layer.Layer<Nonces> =>
  Layer.succeed(Nonces)(nonceStore(capacity));

// -- payloads --------------------------------------------------------------------

/** One ref command: the name, what it was, and what it is to become. */
export const Command = Schema.Struct({
  ref: Schema.String,
  from: Schema.NullOr(Schema.String),
  to: Schema.NullOr(Schema.String),
});

export const Envelope = Schema.Struct({
  type: Schema.tag("auth.request"),
  version: Schema.Literal(1),
  repo: Schema.String,
  operation: Schema.String,
  commands: Schema.Array(Command),
  nonce: Schema.String,
  expiresAt: Schema.String,
});

export const Delegation = Schema.Struct({
  type: Schema.tag("auth.delegate"),
  version: Schema.Literal(1),
  repo: Schema.String,
  capabilities: Schema.Array(Schema.String),
  /**
   * The host this credential may be presented at, when it was minted for one.
   *
   * A replica shares its origin's `RepoID` — that is what makes it a replica —
   * so a credential minted to push *to* a mirror authenticates just as well
   * back *at* the origin. Handing one over is therefore handing the
   * destination a live token for the sender, and the destination is exactly
   * the party a mirror does not have to trust. The audience is inside the
   * signed bytes, so the holder cannot widen it, and it names the host rather
   * than the repository because the repository is the part the two share.
   *
   * Absent on a credential minted for no particular host — `hub credential`
   * hands one to a person, who knows where they are going to spend it — and
   * absent on every credential minted before this field existed, which is why
   * a missing audience is unbound rather than refused.
   */
  audience: Schema.optional(Schema.String),
  expiresAt: Schema.String,
  /** Distinguishes two credentials minted in the same second. */
  nonce: Schema.String,
});

export type Envelope = (typeof Envelope)["Type"];
export type Delegation = (typeof Delegation)["Type"];

const decodeEnvelope = Schema.decodeUnknownEffect(Envelope);
const decodeDelegation = Schema.decodeUnknownEffect(Delegation);

/**
 * The longest a delegated credential may live.
 *
 * A day is the outer bound rather than a suggestion: it is a bearer credential
 * for as long as it is valid, and the only thing keeping that acceptable is
 * that "as long as it is valid" is short.
 */
export const MAX_DELEGATION_SECONDS = 86_400;

/**
 * How far apart two machines' clocks may be before this refuses to care.
 *
 * Only ever widens the lifetime *ceiling*, never the expiry itself: an expired
 * credential is expired.
 */
const CLOCK_SKEW_SECONDS = 300;

const encodePayload = <A>(ordered: A): Uint8Array =>
  encoder.encode(`${JSON.stringify(ordered, null, 2)}\n`);

export const encodeEnvelope = (envelope: Envelope): Uint8Array =>
  encodePayload({
    version: envelope.version,
    type: envelope.type,
    repo: envelope.repo,
    operation: envelope.operation,
    commands: envelope.commands,
    nonce: envelope.nonce,
    expiresAt: envelope.expiresAt,
  });

export const encodeDelegation = (delegation: Delegation): Uint8Array =>
  encodePayload({
    version: delegation.version,
    type: delegation.type,
    repo: delegation.repo,
    capabilities: delegation.capabilities,
    // `undefined` drops the key, which is what keeps an unbound credential
    // byte-identical to the shape that existed before audiences did.
    audience: delegation.audience,
    expiresAt: delegation.expiresAt,
    nonce: delegation.nonce,
  });

// -- base64url ---------------------------------------------------------------------

const toBase64Url = (bytes: Uint8Array): string => {
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
};

const fromBase64Url = (text: string): Uint8Array | null => {
  try {
    const padded = text.replace(/-/g, "+").replace(/_/g, "/");
    const binary = atob(padded.padEnd(Math.ceil(padded.length / 4) * 4, "="));
    const out = new Uint8Array(binary.length);
    for (let index = 0; index < binary.length; index++) out[index] = binary.charCodeAt(index);
    return out;
  } catch {
    return null;
  }
};

// -- what arrived ---------------------------------------------------------------------

export type Presented =
  | { readonly kind: "none" }
  | { readonly kind: "delegated"; readonly credential: string }
  | { readonly kind: "native"; readonly payload: string; readonly signature: string };

export const DELEGATION_PREFIX = "hub1.";
const NATIVE_SCHEME = "Hub-SSH-v1 ";

/**
 * The credential a request carries, whichever way the client sent it.
 *
 * `git` sends credentials as HTTP Basic, so a delegated credential is accepted
 * as the *password* field — and as the username when the password is empty,
 * because that is how `https://<token>@host/repo` arrives. Missing that is how
 * you get a server where `curl` works and `git clone` does not.
 */
export const credentialOf = (request: Request): Presented => {
  const header = request.headers.get("authorization");
  if (header === null) return { kind: "none" };

  if (header.startsWith(NATIVE_SCHEME)) {
    const [payload, signature] = header.slice(NATIVE_SCHEME.length).trim().split(".");
    return payload === undefined || signature === undefined
      ? { kind: "none" }
      : { kind: "native", payload, signature };
  }

  const bearer = header.startsWith("Bearer ") ? header.slice(7).trim() : null;
  if (bearer !== null) return { kind: "delegated", credential: bearer };

  if (header.startsWith("Basic ")) {
    try {
      const decoded = atob(header.slice(6));
      const colon = decoded.indexOf(":");
      if (colon === -1) return { kind: "delegated", credential: decoded };
      const password = decoded.slice(colon + 1);
      return {
        kind: "delegated",
        credential: password.length > 0 ? password : decoded.slice(0, colon),
      };
    } catch {
      return { kind: "none" };
    }
  }

  return { kind: "none" };
};

// -- delegated credentials ---------------------------------------------------------

/**
 * Mint a credential stock `git` can present.
 *
 * The capabilities are what the holder asked for, and verification intersects
 * them with what the *issuer* holds at the time the credential is used — so
 * asking for more than you have produces a credential that authorizes less
 * than it claims, rather than one that authorizes more than you had.
 */
export const mintDelegation = Effect.fn("Auth.mintDelegation")(function* (input: {
  readonly key: PrivateKey;
  readonly repo: RepoId;
  readonly capabilities: ReadonlyArray<string>;
  readonly ttlSeconds: number;
  /** The host it may be spent at; omitted for one that names no host. */
  readonly audience?: string;
  readonly now?: Date;
}) {
  if (input.ttlSeconds <= 0 || input.ttlSeconds > MAX_DELEGATION_SECONDS) {
    return yield* new Invalid({
      field: "ttl",
      reason: `a delegated credential lives between 1 and ${MAX_DELEGATION_SECONDS} seconds`,
    });
  }

  const now = input.now ?? new Date();
  const delegation = {
    type: "auth.delegate",
    version: 1,
    repo: input.repo,
    capabilities: input.capabilities,
    // Lowercased here rather than by every caller: `openDelegation` compares
    // this against an audience the host layer has already lowercased, so an
    // audience minted with any capital in it would name a destination that
    // could never accept it — and at mint time there is still somewhere to
    // put the fix, whereas at the destination there is only a 401.
    audience: input.audience?.toLowerCase(),
    expiresAt: new Date(now.getTime() + input.ttlSeconds * 1000).toISOString(),
    nonce: crypto.randomUUID(),
  } satisfies Delegation;

  const bytes = encodeDelegation(delegation);
  const signature = yield* sign(input.key, bytes, NAMESPACE);
  return `${DELEGATION_PREFIX}${toBase64Url(bytes)}.${toBase64Url(encoder.encode(signature))}`;
});

/**
 * How long a credential minted for a repository's own replication lives.
 *
 * Well inside the ceiling, because nothing has to survive a restart: it is
 * minted when the forward runs and thrown away when it finishes. An hour
 * rather than a minute only so that a large pack does not outlive the
 * credential that started it.
 */
export const REPLICATION_TTL_SECONDS = 3600;

/**
 * What a replication credential claims: everything but `repo.admin`.
 *
 * A mirror carries whatever landed — source branches, trust records, hub
 * events, the rules file — and each of those is charged a different capability
 * at the far boundary, so naming a subset here would be picking which of a
 * repository's refs replicate. Claiming is not holding: verification
 * intersects the claim with what the *issuer* holds, so this authorizes
 * exactly what the key's owner could have pushed by hand and nothing more.
 * `repo.admin` is left out because it is the one capability that would widen
 * rather than narrow — an admin's key already covers this list by implication.
 *
 * A claim this wide is only safe because the credential names the host it may
 * be spent at — see `audience`. Without that, a mirror was handed a token good
 * for nearly everything back at the origin.
 */
export const REPLICATION_CAPABILITIES: ReadonlyArray<string> = CAPABILITIES.filter(
  (capability) => capability !== "repo.admin",
);

/**
 * The host half of a URL, which is what an audience names.
 *
 * The host and not the origin: a destination reached over `http://` on an
 * internal network and `https://` from outside it is one destination, and a
 * check that disagreed would refuse a mirror on account of the scheme its
 * proxy terminated. The port stays, because a second service on the same
 * machine is a different destination.
 */
export const audienceOf = (url: string): string | null => {
  try {
    return new URL(url).host.toLowerCase();
  } catch {
    return null;
  }
};

/**
 * The bearer token to present to a registered remote, if any.
 *
 * A stored `key` beats a stored `credential`, and is the only one of the two
 * that keeps working: every credential a hub-enabled destination accepts is
 * either a signature over the request in hand or a delegation capped at
 * `MAX_DELEGATION_SECONDS`, so a token written into a registry authenticates
 * until tomorrow and then stops. Minting per use has no such day.
 *
 * The delegation is bound to *this* repository's `RepoID` and to the remote's
 * host. The `RepoID` alone was not a bound at all in the case that matters: a
 * replica of this repository carries the same one — that is what makes it a
 * replica — so the token a mirror was handed authenticated back at the sender,
 * for everything but `repo.admin`, until it expired. The destination is
 * precisely the party a mirror does not have to trust, so the host it was
 * registered with travels inside the signed bytes and nowhere else accepts it.
 */
export const present = Effect.fn("Auth.present")(function* (remote: {
  readonly url: string;
  readonly credential: string | null;
  readonly key: string | null;
}) {
  if (remote.key === null) return remote.credential ?? undefined;

  const parsed = parsePrivateKey(remote.key);
  if (Result.isFailure(parsed)) return yield* parsed.failure;

  const stored = yield* readGenesis();
  if (stored === null) {
    return yield* new Invalid({
      field: "key",
      reason: "this repository has no genesis, so there is no identity to mint a credential for",
    });
  }

  const audience = audienceOf(remote.url);
  if (audience === null) {
    // Refused rather than minted unbound: a credential nobody can name a host
    // for is one that works everywhere, which is the failure this binding
    // exists to close.
    return yield* new Invalid({
      field: "url",
      reason: `'${remote.url}' has no host to bind a minted credential to`,
    });
  }

  return yield* mintDelegation({
    key: parsed.success,
    repo: stored.genesis.repoId,
    capabilities: REPLICATION_CAPABILITIES,
    audience,
    ttlSeconds: REPLICATION_TTL_SECONDS,
  });
});

export interface Delegated {
  readonly signer: Fingerprint;
  readonly delegation: Delegation;
}

/**
 * Check a delegated credential's shape and signature.
 *
 * Says nothing about membership — that is the trust graph's answer, and it is
 * asked separately in `authenticate` so that "this signature is real" and
 * "this signer is allowed" stay two questions.
 */
export const openDelegation = Effect.fn("Auth.openDelegation")(function* (
  credential: string,
  repo: RepoId,
  now: Date,
  /** The host this request arrived at, or `null` where none is known. */
  audience: string | null,
) {
  if (!credential.startsWith(DELEGATION_PREFIX)) return null;

  const [payload, signature] = credential.slice(DELEGATION_PREFIX.length).split(".");
  if (payload === undefined || signature === undefined) return null;

  const bytes = fromBase64Url(payload);
  const armored = fromBase64Url(signature);
  if (bytes === null || armored === null) return null;

  const json = yield* Effect.try({
    try: () => JSON.parse(decoder.decode(bytes)),
    catch: () => new Invalid({ field: "credential", reason: "not JSON" }),
  }).pipe(Effect.orElseSucceed(() => null));
  if (json === null) return null;

  const delegation = yield* decodeDelegation(json).pipe(Effect.orElseSucceed(() => null));
  if (delegation === null) return null;

  // The repository is inside the signed bytes, so a credential minted for one
  // repository presents as garbage at any other.
  if (delegation.repo !== repo) return null;
  // And a credential minted for one *host* presents as garbage at any other,
  // which is the check the `RepoID` cannot make: every replica of this
  // repository answers to the same one. Unbound credentials — what
  // `hub credential` hands a person — carry no audience and skip this;
  // a bound one arriving where the host is unknown is refused rather than
  // waved through, since the holder chose the binding and can mint without.
  if (delegation.audience !== undefined && delegation.audience !== audience) return null;
  const expiry = Date.parse(delegation.expiresAt);
  if (Number.isNaN(expiry) || expiry <= now.getTime()) return null;
  // Enforced on the verifying side as well as the minting side. The holder
  // signs these themselves, so a cap only this server's `mintDelegation`
  // applied would be a cap anybody could opt out of by writing their own.
  //
  // The skew allowance is what stops a credential minted at exactly the
  // documented maximum from being refused by a server whose clock is a second
  // behind the minter's — a rejection nobody could diagnose from either side.
  if (expiry - now.getTime() > (MAX_DELEGATION_SECONDS + CLOCK_SKEW_SECONDS) * 1000) return null;

  const key = yield* verify(decoder.decode(armored), bytes, NAMESPACE).pipe(
    Effect.catchTag("Invalid", () => Effect.succeed(null)),
  );
  if (key === null) return null;

  return { signer: yield* fingerprint(key), delegation };
});

// -- native envelopes ---------------------------------------------------------------

export const signEnvelope = Effect.fn("Auth.signEnvelope")(function* (
  key: PrivateKey,
  envelope: Envelope,
) {
  const bytes = encodeEnvelope(envelope);
  const signature = yield* sign(key, bytes, NAMESPACE);
  return `${NATIVE_SCHEME}${toBase64Url(bytes)}.${toBase64Url(encoder.encode(signature))}`;
});

export interface Proved {
  readonly signer: Fingerprint;
  readonly envelope: Envelope;
}

/**
 * Check an envelope: signature, repository, operation and freshness.
 *
 * The nonce is *not* spent here. Spending it is what enforces single use, and
 * the store that records a spent one is bounded — so spending on a signature
 * alone let anybody with a throwaway key turn that store over and evict the
 * record of a genuine spend, re-opening the replay window it exists to close.
 * A key this repository never granted can now burn nothing: the caller spends
 * the nonce once membership has been established.
 */
export const openEnvelope = Effect.fn("Auth.openEnvelope")(function* (input: {
  readonly payload: string;
  readonly signature: string;
  readonly repo: RepoId;
  readonly operation: string;
  readonly now: Date;
}) {
  const bytes = fromBase64Url(input.payload);
  const armored = fromBase64Url(input.signature);
  if (bytes === null || armored === null) return null;

  const json = yield* Effect.try({
    try: () => JSON.parse(decoder.decode(bytes)),
    catch: () => new Invalid({ field: "credential", reason: "not JSON" }),
  }).pipe(Effect.orElseSucceed(() => null));
  if (json === null) return null;

  const envelope = yield* decodeEnvelope(json).pipe(Effect.orElseSucceed(() => null));
  if (envelope === null) return null;

  if (envelope.repo !== input.repo) return null;
  // Binding the operation is what stops a signature for `git-upload-pack`
  // being presented at `git-receive-pack`.
  if (envelope.operation !== input.operation) return null;

  const expiry = Date.parse(envelope.expiresAt);
  if (Number.isNaN(expiry) || expiry <= input.now.getTime()) return null;

  const key = yield* verify(decoder.decode(armored), bytes, NAMESPACE).pipe(
    Effect.catchTag("Invalid", () => Effect.succeed(null)),
  );
  if (key === null) return null;

  return { signer: yield* fingerprint(key), envelope };
});

// -- the guard ------------------------------------------------------------------------

export interface Authenticated {
  /** `null` when the request is anonymous, which only a public repository allows. */
  readonly principal: Member | null;
  readonly signer: Fingerprint | null;
  /** What this request may do — narrowed by a delegated credential's scope. */
  readonly capabilities: ReadonlyArray<string>;
  readonly projection: Projection;
  /** Foreign identity view used when membership resolved through a PrincipalID. */
  readonly identity?: ResolvedIdentity;
  /**
   * The envelope a native client signed, when it signed one.
   *
   * Kept because the commands inside it are the point: the guard cannot check
   * them — the push body has not been read yet — so the promise that a
   * signature covers *these refs moving to these oids* is only kept if the
   * policy boundary holds the push to them later. `null` for a delegated
   * credential, which makes no claim about particular refs.
   */
  readonly envelope: Envelope | null;
}

export type Outcome =
  | { readonly ok: true; readonly authenticated: Authenticated }
  | { readonly ok: false; readonly status: 401 | 403; readonly reason: string };

/**
 * The 401's `www-authenticate`, carrying everything a native client needs to
 * sign its retry: the single-use nonce, and the RepoID the envelope must
 * bind. The RepoID is the repository's stable public identity, not secret
 * material or a grant — and without it a browser key on a *private*
 * repository could never bootstrap: the identity used to be fetched from
 * `/whoami`, which is exactly the kind of read the 401 was refusing.
 */
const challenge = (nonce: string, repo?: RepoId) => ({
  "www-authenticate": `Basic realm="git", Hub-SSH-v1 realm="git", nonce="${nonce}"${
    repo === undefined ? "" : `, repo="${repo}"`
  }`,
});

interface Asked {
  /**
   * What the request needs — any *one* of these, not all of them.
   *
   * A list because a push is charged `source.push` or `source.delete` and the
   * guard cannot see which it is; the policy boundary, which reads the
   * commands, makes the precise charge.
   */
  readonly capability: ReadonlyArray<string>;
  readonly now?: Date;
}

/**
 * Identify the requester and decide whether they may proceed.
 *
 * Returns the principal rather than a bare yes: the policy boundary needs to
 * know *who*, and recovering that with a second lookup is how the two come
 * apart.
 */
export const authenticate = Effect.fn("Auth.authenticate")(function* (
  input: Asked &
    (
      | { readonly request: Request }
      /** A key the transport already proved the caller holds: an SSH login. */
      | { readonly key: Fingerprint }
    ),
) {
  const now = input.now ?? new Date();

  // Not swallowed: `readGenesis` already answers `null` for a repository that
  // has none, so a *failure* here means the repository's identity could not be
  // read at all. Treating that as "no members" would open a private repository
  // to anybody the moment its storage hiccuped.
  const stored = yield* readGenesis().pipe(
    Effect.catchTag("Invalid", (error) => Effect.fail(error)),
  );
  if (stored === null) {
    // Not hub-enabled: no identity, and so no membership to grant anything.
    // Reads are served as a plain git repository's always have been; writes
    // are not, unless the host has said otherwise — and this is the one place
    // that covers *every* write, not only the ones that move a ref. Checked at
    // the ref boundary alone, it left webhook and remote registration, the
    // remote-push verb and LFS uploads reachable by anybody.
    const open = yield* Effect.serviceOption(AnonymousWrites);
    if (!readOnly(input.capability) && !Option.getOrElse(open, () => false)) {
      return {
        ok: false,
        status: 403,
        reason:
          "this repository has no membership to authorize a write; run `hub init` to give it one",
      } as const;
    }
    return {
      ok: true,
      authenticated: {
        principal: null,
        signer: null,
        capabilities: input.capability,
        projection: EMPTY,
        envelope: null,
      },
    } as const;
  }

  const projection = yield* folded(stored.genesis);
  const presented = "key" in input ? ({ kind: "proven" } as const) : credentialOf(input.request);
  const nonces = yield* Nonces;

  if (presented.kind === "none") {
    // Anonymous reads are a repository policy question; anonymous writes never
    // are. Either way the answer carries a fresh nonce, so a native client
    // learns how to sign its retry from the rejection itself.
    return input.capability.includes(INBOX_SUBMIT)
      ? ({
          ok: true,
          authenticated: {
            principal: null,
            signer: null,
            capabilities: [INBOX_SUBMIT],
            projection,
            envelope: null,
          },
        } as const)
      : readOnly(input.capability) && anonymousReadAllowed(projection)
        ? ({
            ok: true,
            authenticated: {
              principal: null,
              signer: null,
              capabilities: ["repo.read"],
              projection,
              envelope: null,
            },
          } as const)
        : ({
            ok: false,
            status: 401,
            reason: "authentication required",
            nonce: yield* nonces.issue(300),
            repo: projection.repoId,
          } as const);
  }

  // The audience a host-bound credential is checked against comes from the
  // host layer, which is the only thing that knows what host a request truly
  // arrived at (see `RequestAudience`). Required rather than optional with a
  // fall back to `input.request.url`: that fallback is right on exactly one
  // kind of platform and silently reopens the replay hole on the others, so a
  // host that omits the layer must fail to compile rather than fail closed
  // where nobody looks.
  const audience = yield* RequestAudience;

  const identified =
    "key" in input
      ? { signer: input.key }
      : presented.kind === "delegated"
        ? yield* openDelegation(presented.credential, projection.repoId, now, audience)
        : presented.kind === "native"
          ? yield* openEnvelope({
              payload: presented.payload,
              signature: presented.signature,
              repo: projection.repoId,
              operation: operationOf(input.request),
              now,
            })
          : null;

  if (identified === null) {
    // A repository anonymous readers may clone stays readable even when the
    // credential presented is nonsense: `git` sends whatever a credential
    // helper has for the host, and refusing here would break clones for
    // people whose only mistake was having an unrelated entry.
    return input.capability.includes(INBOX_SUBMIT)
      ? ({
          ok: true,
          authenticated: {
            principal: null,
            signer: null,
            capabilities: [INBOX_SUBMIT],
            projection,
            envelope: null,
          },
        } as const)
      : readOnly(input.capability) && anonymousReadAllowed(projection)
        ? ({
            ok: true,
            authenticated: {
              principal: null,
              signer: null,
              capabilities: ["repo.read"],
              projection,
              envelope: null,
            },
          } as const)
        : ({
            ok: false,
            status: 401,
            reason: "credential did not verify",
            nonce: yield* nonces.issue(300),
            repo: projection.repoId,
          } as const);
  }

  // Any one of them: a holder of `source.delete` and a holder of
  // `source.push` are both entitled to reach receive-pack, and which of the
  // two a given command needs is settled behind the guard.
  let authorized = yield* Verify.authorizeKey({
    projection,
    signer: identified.signer,
    capability: input.capability[0] ?? "repo.read",
    at: now,
  });
  for (const capability of input.capability.slice(1)) {
    if (authorized.ok) break;
    authorized = yield* Verify.authorizeKey({
      projection,
      signer: identified.signer,
      capability,
      at: now,
    });
  }
  if (!authorized.ok) {
    // A repository anonymous readers may clone must not become *less*
    // readable because a credential was presented: `git` sends one on every
    // request once it has any, and refusing here would break a clone that
    // works without it.
    if (input.capability.includes(INBOX_SUBMIT)) {
      return {
        ok: true,
        authenticated: {
          principal: null,
          signer: identified.signer,
          capabilities: [INBOX_SUBMIT],
          projection,
          envelope: null,
        },
      } as const;
    }
    if (readOnly(input.capability) && anonymousReadAllowed(projection)) {
      return {
        ok: true,
        authenticated: {
          principal: null,
          signer: identified.signer,
          capabilities: ["repo.read"],
          projection,
          envelope: null,
        },
      } as const;
    }
    return { ok: false, status: 403, reason: authorized.reason } as const;
  }

  // Spent here, and not where the envelope was opened: single use is enforced
  // by a bounded store, and a store an unauthenticated caller can fill is one
  // whose oldest entries fall out — taking with them the record that a genuine
  // nonce had been used, inside its own lifetime. Behind the membership check
  // the only keys that can fill it are keys this repository granted.
  if ("envelope" in identified) {
    const spent = yield* nonces.consume(identified.envelope.nonce);
    if (!spent) {
      return {
        ok: false,
        status: 401,
        reason: "this request has already been made",
        nonce: yield* nonces.issue(300),
        repo: projection.repoId,
      } as const;
    }
  }

  // A delegated credential narrows: the holder gets the intersection of what
  // the issuer holds and what the credential claims, so a stolen credential
  // scoped to `repo.read` cannot push even if its issuer could.
  const scoped =
    "delegation" in identified
      ? identified.delegation.capabilities.filter((capability) =>
          permitsCapability(authorized.principal, capability),
        )
      : authorized.principal.capabilities;

  // `permits`, not an exact match: a credential scoped `repo.admin` covers
  // `repo.read`, and `hub.check:*` covers `hub.check:test`.
  if (
    "delegation" in identified &&
    !input.capability.some((capability) => permits(scoped, capability))
  ) {
    return {
      ok: false,
      status: 403,
      reason: `this credential is not scoped for ${input.capability.join(" or ")}`,
    } as const;
  }

  const baseAuthentication: Authenticated = {
    principal: authorized.principal,
    signer: identified.signer,
    capabilities: scoped,
    projection,
    envelope: "envelope" in identified ? identified.envelope : null,
  };
  const authenticated: Authenticated =
    authorized.identity === undefined
      ? baseAuthentication
      : { ...baseAuthentication, identity: authorized.identity };
  return { ok: true, authenticated } as const;
});

/** The projection a repository with no genesis presents: nothing is known. */
const EMPTY: Projection = {
  // SAFETY: a repository with no genesis has no identity; this value is never
  // compared against a real one, because `authenticate` returns before any
  // membership check when the genesis is absent.
  repoId: "" as RepoId,
  head: null,
  members: new Map(),
  former: new Map(),
  revoked: new Map(),
  principals: new Map(),
  formerPrincipals: new Map(),
  revokedPrincipals: new Map(),
  roots: [],
  threshold: 0,
  checkpoint: null,
  checkpoints: [],
  rejected: [],
};

/**
 * Who is making the request being handled.
 *
 * A service rather than an argument threaded through every handler: the guard
 * runs at the host's edge and the policy boundary runs deep inside a push, and
 * the two would otherwise have to agree about a parameter on everything in
 * between. Provided per request by whichever host authenticated it.
 */
export class Requester extends Context.Service<Requester, Authenticated>()("server/Requester") {}

/**
 * Whether this requester reached receive-pack through the inbox door alone.
 *
 * The three inbox grants above mint exactly `[INBOX_SUBMIT]` and nothing else,
 * which is what makes the set itself the test: a member who also happens to be
 * able to submit holds their own capabilities beside it, and a repository with
 * no genesis running open writes holds `WRITE` beside it. Both of those are
 * callers the boundary already knows, and neither is what this narrows.
 *
 * It narrows the one caller nothing else has judged yet. `git-inbox: 1`
 * authenticates *before* any membership is established — that is the point of
 * an inbox — so everything downstream has to treat this requester as the
 * unauthenticated stranger they are, rather than as a writer whose refs merely
 * get refused later.
 */
export const inboxOnly = (who: Authenticated): boolean =>
  who.capabilities.length === 1 && who.capabilities[0] === INBOX_SUBMIT;

/**
 * The trust fold, remembered by the log head it was folded from.
 *
 * Every request runs it, and it is an Ed25519 verification per signature per
 * record — so an anonymous `GET /info/refs` loop is an amplifier without this,
 * paying nothing to make the server pay for a full fold each time. The result
 * is a pure function of the log head, which the memo is keyed by, so a stale
 * answer is not possible: the moment anything appends, the key changes.
 *
 * One entry per *repository*, replaced when its log moves — not one per state.
 * Keyed by the state, a repository that appends often (hourly checkpoints are
 * enough) filled the whole map with its own history and evicted every other
 * repository the host serves, reinstating the per-request fold this exists to
 * prevent. Nothing ever wants two folds of one repository at two heads, so a
 * moved head replaces rather than adds, and the bound counts repositories.
 *
 * Least-recently-used, not first-in: a host with more repositories than the
 * bound serves them in some order, and evicting by insertion evicts whichever
 * happens to be oldest rather than whichever is idle.
 *
 * The key is the *storage*, not the RepoID. An origin and its mirror under one
 * host have the same genesis bytes and therefore the same RepoID, and right
 * after a replication the same log head as well — while what they can actually
 * read need not agree, since refs are applied without a connectivity check. So
 * whichever folded first answered for both, and a revocation present on the
 * origin could be served away by the mirror's projection. See `Storage`.
 */
const FOLDS = 256;
const folds = new Map<string, { readonly head: Oid | null; readonly projection: Projection }>();

const folded = Effect.fn("Auth.folded")(function* (genesis: Genesis) {
  const repository = yield* Repository;
  const head = yield* repository.resolve(LOG_REF);
  const where = yield* storageOf();
  const key = `${where}\u0000${genesis.repoId}`;

  const known = folds.get(key);
  if (known !== undefined && known.head === head) {
    // Re-inserted so iteration order is least-recently-used first.
    folds.delete(key);
    folds.set(key, known);
    return known.projection;
  }

  const projection = yield* project(genesis);
  folds.delete(key);
  folds.set(key, { head, projection });
  while (folds.size > FOLDS) {
    const oldest = folds.keys().next();
    if (oldest.done === true) break;
    folds.delete(oldest.value);
  }
  return projection;
});

/**
 * Whether this host serves writes to repositories that have no identity.
 *
 * §14 is unconditional that anonymous does not get `source.push`, and a
 * repository with no genesis has no membership to grant it — so the default is
 * to refuse, which is also what every stock git host does with an unconfigured
 * bare repository. It is a *host* decision rather than a repository one for the
 * only reason a host ever gets to decide anything here: a repository with no
 * identity has no way to state a policy of its own.
 *
 * It lives beside the guard rather than beside the policy boundary because the
 * guard is what every surface passes through — smart-HTTP, the JSON verbs, LFS
 * uploads and webhook and remote registration alike. Checked only at the ref
 * boundary, it left every write that does not move a ref wide open.
 */
export class AnonymousWrites extends Context.Service<AnonymousWrites, boolean>()(
  "server/AnonymousWrites",
) {}

export const anonymousWrites = (allowed: boolean): Layer.Layer<AnonymousWrites> =>
  Layer.succeed(AnonymousWrites)(allowed);

/**
 * The host a host-bound delegation must match — the authority the request
 * *actually* arrived at, as only the host layer can know it.
 *
 * The audience half of a delegation exists to stop a mirror replaying, back at
 * the origin, the near-admin token it was handed. That check is only as strong
 * as the host it compares against, and the request URL is the wrong place to
 * read it on a self-hosted server: there the URL's host is the client's `Host`
 * header, which the party the binding distrusts can set to whatever the token
 * names. So the host provides the audience it validated instead — the header
 * matched against its configured authorities, or `null` where none matched,
 * which refuses every host-bound credential (the same fail-closed choice
 * `openDelegation` already makes for an unknown host).
 *
 * A platform whose request URL *is* the true destination — Cloudflare serves
 * the very request the edge received — says so with `arrivedAtRequestUrl`.
 * There is no default: the fallback is right on exactly one kind of platform
 * and silently reopens the replay hole on every other, so each host names the
 * reading it is entitled to and a host that names none fails to compile.
 */
export class RequestAudience extends Context.Service<RequestAudience, string | null>()(
  "server/RequestAudience",
) {}

export const requestAudience = (host: string | null): Layer.Layer<RequestAudience> =>
  Layer.succeed(RequestAudience)(host);

/**
 * The audience for a platform that serves the request its edge received.
 *
 * Sound only where the request URL's host cannot be set by the client — where
 * routing to this code *is* the proof that the host is the one configured for
 * it, as Cloudflare's is. Written as a named constructor rather than left to
 * each host to spell as `requestAudience(audienceOf(request.url))`, so the
 * claim has one place to be read, one place to be searched for, and a name
 * that says what is being assumed.
 *
 * A deploy topology that invalidates it — a second custom domain, a shared or
 * wildcard route reaching one instance under more than one host — makes this
 * the wrong reading, and the host should validate a header allowlist the way
 * `host/Node.ts` does instead.
 */
export const arrivedAtRequestUrl = (request: Request): Layer.Layer<RequestAudience> =>
  requestAudience(audienceOf(request.url));

/** Anonymous, for the paths that never authenticated anybody. */
export const anonymous: Authenticated = {
  principal: null,
  signer: null,
  capabilities: [],
  projection: EMPTY,
  envelope: null,
};

export const requester = (authenticated: Authenticated): Layer.Layer<Requester> =>
  Layer.succeed(Requester)(authenticated);

/**
 * The same value as a per-request context rather than a layer.
 *
 * A layer has to be part of the graph a router is built from, which means one
 * router per request — and the router carries the whole API's handler tree and
 * a `Scope` nobody closes. `HttpRouter.toWebHandler` takes a context per call
 * for exactly this: the router is built once, and who is asking arrives with
 * the request instead of with the graph.
 */
export const requesterContext = (authenticated: Authenticated): Context.Context<Requester> =>
  Context.make(Requester, authenticated);

/**
 * The guard both HTTP surfaces call.
 *
 * Returns the refusal *or* who the requester turned out to be, because the
 * second is what the rest of the request needs: a push is judged against the
 * pusher, and re-deriving that later would mean authenticating twice — which,
 * with single-use nonces, means failing the second time.
 */
export const guard = Effect.fn("Auth.guard")(function* (request: Request) {
  const outcome = yield* authenticate({ request, capability: requiredCapability(request) });
  if (outcome.ok) return { denied: null, authenticated: outcome.authenticated };

  return {
    denied: new Response(outcome.reason, {
      status: outcome.status,
      headers:
        outcome.status === 401 && "nonce" in outcome
          ? challenge(outcome.nonce, "repo" in outcome ? outcome.repo : undefined)
          : {},
    }),
    authenticated: anonymous,
  };
});

const operationOf = (request: Request): string => {
  const last = new URL(request.url).pathname.split("/").at(-1);
  return last === "git-receive-pack" || last === "git-upload-pack"
    ? last
    : `${request.method} ${new URL(request.url).pathname}`;
};

const permitsCapability = (member: Pick<Member, "capabilities">, capability: string): boolean =>
  permits(member.capabilities, capability);

/**
 * Whether anonymous readers may clone.
 *
 * A repository that has never granted `repo.read` to anybody is treated as
 * public, which is what an open-source project's repository is: the grants
 * exist to *restrict*, and a repository with no read grants has restricted
 * nothing.
 */
export const anonymousReadAllowed = (projection: Projection): boolean => {
  // `former` as well as `members`: revocation moves a member out of the one
  // and into the other, so looking only at current members would make a
  // private repository world-readable the moment its last reader was revoked
  // — the exact opposite of what revoking them was for.
  //
  // `permits`, not `includes`: `repo.admin` carries `repo.read`, and a
  // repository whose members are all admins had restricted reading just as
  // surely as one that granted `repo.read` by name.
  for (const member of projection.members.values()) {
    if (permitsCapability(member, "repo.read")) return false;
  }
  for (const member of projection.former.values()) {
    if (permitsCapability(member, "repo.read")) return false;
  }
  for (const member of projection.principals.values()) {
    if (permitsCapability(member, "repo.read")) return false;
  }
  for (const member of projection.formerPrincipals.values()) {
    if (permitsCapability(member, "repo.read")) return false;
  }
  return true;
};

export type AuthRequirements = Repository | Nonces;
