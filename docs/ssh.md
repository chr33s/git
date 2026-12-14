# Git over SSH (sketch)

Status: the core seams are built (below); the SSH channel and host are a
sketch. The goal is to serve `git clone ssh://host/repo` and `git push` from
stock git through `@chr33s/ssh`'s `SshServer`, reusing the smart-HTTP core.

## What git does on the wire

Observed with git 2.56.1 through a logging `GIT_SSH_COMMAND`:

| exchange  | env                      | who finishes first                                    |
| --------- | ------------------------ | ----------------------------------------------------- |
| push      | none                     | client closes stdin after the pack, then server exits |
| clone, v2 | `GIT_PROTOCOL=version=2` | client sends a final flush and closes stdin           |
| clone, v0 | none                     | server exits after the pack; client closes later      |

What differs from smart HTTP:

1. **No `# service=` preamble.** The advertisement starts with the first ref
   line (v0) or `version 2` (v2), and the server sends it as soon as the exec
   starts, unprompted.
2. **One stream, many requests.** v2 sends `ls-refs`, then `fetch` (and more
   `fetch` rounds) on the same stdin; a bare flush where a command would start
   ends the session. A v0 fetch is _stateful_ `multi_ack_detailed`: the client
   sends haves, a flush, then **waits** for ACK/NAK before sending more. It
   does not resend earlier haves.
3. **EOF is not a request boundary.** Every reader stops at a flush or at the
   pack trailer. git closes stdin after the push pack, but nothing obliges
   other clients (libgit2, JGit, go-git) to do that.

## Seams in the core (built)

All four are in place and HTTP's behaviour is unchanged. `src/server/Framing.test.ts`
and the `trailer framing` suite in `src/git/Pack.test.ts` drive each one with a
peer that keeps its side open.

1. **One reader per channel.** `UploadPack.readFrom(reader, version, framing)`
   reads one request from a `PktReader` the caller keeps, so a request that
   follows another on the same stream is not lost in the first one's read-ahead.
   Under `"stream"` framing, a bare flush (or a closed stream) where a v2
   command would start returns `{ _tag: "End" }`. Under `"request"` it is still
   the HTTP auth `Probe`. `read` is unchanged.

   v0 + `"stream"` is refused (`Invalid`). Only the first round of a stateful v0
   negotiation carries wants; later rounds are haves only, which `readV0` (the
   stateless-rpc body reader) cannot parse. That reading belongs to
   `negotiateV0`.

2. **Advertisements without the preamble.** `UploadPack.advertiseLines(version)`,
   `UploadPack.advertisementLines(input)` and
   `Protocol.advertiseLines(service)` return the pkt-lines through the closing
   flush. `UploadPack.framed(service, lines)` adds HTTP's `# service=` line and
   flush. v2 has no preamble on either transport.

3. **receive-pack off `Request`.** `Protocol.receive(input, framing)` returns
   the report bytes, or `null` when there is nothing to report.
   `Protocol.receivePack(request)` opens the body and wraps the result in a
   `Response`. Under `"stream"`:
   - the pack is imported with `end: "trailer"` (see below);
   - a refused push's pack is walked to its trailer by `Pack.skip`, charged to
     the same import budget, instead of read to an end of input that never
     comes. It is walked only when a command created or moved a ref, because a
     delete-only push sends no pack;
   - a bare flush (nothing to push) gets no report.

4. **A byte ceiling that is not `RequestBody`.** `RequestBody.limited(source,
   limit, budget)` is the counting generator `open` now uses. The SSH side
   applies it per exchange.

**Pack framing.** `Pack.PackEnd` is `"input" | "trailer"`, threaded through
`unpack`, `ingest`, `skip` and `Repository.unpack(pack, { end })`. Before this,
both import paths waited for end of input: `ingest` buffered until the stream
ended, and `Source.trailer()` read once more to reject trailing junk. Under
`"trailer"`:

- `trailer()` refuses junk already received but does not wait for more;
- `ingest` runs the boundary walk on bytes as they arrive, so the trailer is
  where buffering stops. That walk is the one `retain` needs, so `retain` reuses
  it and a kept pack costs no extra decode. A pack that outgrows `retainUpTo`
  mid-walk is replayed into a streaming `unpack`.

## `src/server/Ssh.ts`

This file has no `node:*` imports and does not depend on `@chr33s/ssh`. It
takes a channel shaped like `ServerChannel` (structural, so the package stays
an optional peer). The host owns the `SshServer`.

```ts
/**
 * git-upload-pack / git-receive-pack on one SSH exec channel.
 *
 * The channel is the whole session: advertisement, then requests, until a
 * bare flush (v2), `done` (v0 fetch) or the report (push).
 */
import { Effect, Stream } from "effect";

export interface Channel {
  readonly stdin: ReadableStream<Uint8Array>;
  writeStdout(data: Uint8Array): Promise<void>;
  writeStderr(data: Uint8Array | string): Promise<void>;
}

export interface Exec {
  readonly service: "git-upload-pack" | "git-receive-pack";
  readonly path: string;
}

/** `git-upload-pack '/a/b.git'` -> { service, path }. Anything else is refused. */
export const parseExec = (command: string): Exec | null => {
  const match = /^(git-upload-pack|git-receive-pack) '((?:[^']|'\\'')+)'$/.exec(command);
  if (match === null) return null;
  const path = match[2]!.replaceAll("'\\''", "'"); // SAFETY: group 2 is non-optional
  return { service: match[1] as Exec["service"], path }; // SAFETY: alternation of exactly these two
};

export const versionOf = (env: ReadonlyMap<string, string>): 0 | 2 =>
  (env.get("GIT_PROTOCOL") ?? "").split(":").includes("version=2") ? 2 : 0;

const write = (channel: Channel, bytes: Uint8Array) =>
  Effect.tryPromise({ try: () => channel.writeStdout(bytes), catch: hungUp });

const pipe = (channel: Channel, body: ReadableStream<Uint8Array> | null) =>
  body === null
    ? Effect.void
    : Stream.fromReadableStream({ evaluate: () => body, onError: hungUp }).pipe(
        Stream.runForEach((chunk) => write(channel, chunk)),
      );

export const uploadPack = Effect.fn("Ssh.uploadPack")(function* (
  channel: Channel,
  version: 0 | 2,
  options: UploadPack.Options,
) {
  const reader = new PktReader(channel.stdin);
  for (const line of yield* UploadPack.advertiseLines(version, options)) {
    yield* write(channel, line);
  }

  if (version === 2) {
    for (;;) {
      const command = yield* UploadPack.readFrom(reader, 2, "stream", limits);
      if (command._tag === "End") return;
      const response = yield* UploadPack.respond(command, options);
      yield* pipe(channel, response.body);
    }
  }

  // v0: stateful negotiation. Haves accumulate across rounds; each round is
  // answered on its own, and only `done` (or `ACK ready`) produces the pack.
  yield* UploadPack.negotiateV0(reader, (bytes) => write(channel, bytes), options);
});

export const receivePack = Effect.fn("Ssh.receivePack")(function* (channel: Channel) {
  for (const line of yield* Protocol.advertiseLines("git-receive-pack")) {
    yield* write(channel, line);
  }
  const limits = yield* RequestLimits.current;
  const report = yield* Protocol.receive(
    RequestBody.limited(channel.stdin, limits.receiveBytes, "receive-pack bytes"),
    "stream",
  );
  if (report !== null) yield* write(channel, report);
});
```

`negotiateV0` is the only new protocol logic. Use v2-only as the first cut: a
v0 `git-upload-pack` exec answers `ERR` and the advertisement is not sent.

```ts
const refuseV0 = write(
  channel,
  pkt("ERR protocol v0 over ssh is not supported; set protocol.version=2\n"),
);
```

git ≥ 2.26 asks for v2 over SSH by default, so the `ERR` only reaches old clients
or ones configured with `protocol.version=0`. receive-pack has no v2 and is a
single round, so it works from the start.

## Host side

The host maps SSH to the same `Repository` and `Auth.Requester` layers an HTTP
request gets:

```ts
// host/Ssh.ts  (Node: net socket -> SshSocket; Cloudflare: connect() -> DO)
const server = new SshServer({
  hostKeys: [hostKey], // persistent; from Config / DO storage
  authMethods: ["publickey"],
  onAuth: async (ctx) =>
    ctx.method === "publickey" && (await knownKey(ctx.username, ctx.blob)) ? true : false,
  onSession: (session, conn) => {
    session.onExec = (command, channel) =>
      runtime.runPromise(
        Effect.gen(function* () {
          const exec = Ssh.parseExec(command);
          if (exec === null) return yield* refuse(channel, "not a git command");
          const requester = yield* requesterForKey(conn.username, keyOf(conn)); // -> Auth.Authenticated
          const run =
            exec.service === "git-upload-pack"
              ? Ssh.uploadPack(channel, Ssh.versionOf(session.env), yield* uploadOptions)
              : Ssh.receivePack(channel);
          yield* run.pipe(
            Effect.provide(repositoryLayer(exec.path)), // same resolution + read/write authz as HTTP
            Effect.provideService(Auth.Requester, requester),
          );
        }).pipe(Effect.catch((error) => fail(channel, error))), // `ERR`/stderr + exit 1
      );
  },
});
```

- **Identity.** The SSH handshake proves the client holds the key, the same
  proof a signed request gives. `Authenticated.signer` is that key's
  fingerprint (`crypto/SshSignature.ts` already handles Ed25519) and
  `envelope` is `null`, so `Policy.uncovered` constrains nothing and
  `Policy.gate` and capabilities do the authorization. No policy requires an
  envelope. `coveredByEnvelope` is the only code that reads one, and it treats
  `null` as "no claim about particular refs", the same as a delegated
  credential today. An envelope narrows a push; its absence never widens one.
- **Errors.** Before the advertisement, send `ERR <reason>` as a pkt-line on
  stdout (git prints it as `fatal: remote error: …`). After it, use side-band 3
  when negotiated, otherwise stderr plus exit status 1. `httpApiStatus` does not
  apply.
- **Promise/Effect edge.** Only `host/Ssh.ts` calls `runPromise`. `Ssh.ts` is
  plain Effect with `R` limited to the services HTTP already uses.
- **Cloudflare.** Workers `connect()` hands the socket to the repository's
  Durable Object, the same DO that serves HTTP. Inbound TCP needs Spectrum
  (beta). The host key lives in DO storage or a secret.

## Order

1. ~~Seams 1–4 with no behaviour change; the HTTP suites stay green.~~ Done.
2. `Ssh.ts` v2 upload-pack and receive-pack. Interop tests drive the real `git`
   through `GIT_SSH_COMMAND` running an in-process `SshServer` over
   `createSocketPair`, or a Node TCP listener with real `ssh`.
3. `host/Ssh.ts` on Node, then the Cloudflare `connect()` path.
4. `negotiateV0` if old clients matter.
5. Client: a duplex `Transport` variant (pkt-line stream) so `client/Fetch`
   can dial `git+ssh://` from Worker and CLI hosts through `openTcp`.
