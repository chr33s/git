# Git over SSH (sketch)

Status: the core seams and the channel handler (`src/server/Ssh.ts`) are
built; the SSH host is a sketch. The goal is to serve `git clone ssh://host/repo` and `git push` from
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

## `src/server/Ssh.ts` (built)

`Ssh.serve(channel, exec, gitProtocol)` serves one exec on a duplex channel and
returns its exit status. `Ssh.Channel` is the part of an SSH session channel it
uses (`stdin`, `writeStdout`, `writeStderr`); `@chr33s/ssh`'s `ServerChannel`
fits it structurally, so this file depends on no SSH library and imports no
`node:*`.

- `parseExec` accepts exactly `git-upload-pack '<path>'` or
  `git-receive-pack '<path>'`, undoing git's `sq_quote`. Anything else is not
  a git command.
- **Fetch** is v2 only: it sends the advertisement, then repeats `readFrom` →
  `respond` → pipe to stdout until `End`. The negotiation byte budget restarts
  for each command. A v0 exec gets `ERR v0 over ssh is not supported; set
  protocol.version=2`. git ≥ 2.26 asks for v2 by default.
- **Push** sends the receive-pack advertisement, then runs `Protocol.receive`
  in stream framing on stdin capped by `RequestBody.limited`, then writes the
  report.
- **Errors.** A failure before the advertisement is an `ERR` pkt-line, which git
  prints as `fatal: remote error: …`. After it, the reason goes to stderr and
  the exit status is 1. A peer that hangs up (`ChannelClosed`) gets nothing.

`src/server/Ssh.interop.test.ts` runs stock git with `GIT_SSH_COMMAND` set to
`src/testing/SshExec.node.ts`, which serves the exec on stdio from a repository
on disk. It covers push (git's `fsck --strict` accepts the result, and the pack
is retained), v2 clone and incremental fetch, v2 `ls-remote`, delete-only push,
up-to-date push, and the v0 refusal. It tests the protocol, not SSH.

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
    session.onExec = async (command, channel) => {
      const exec = Ssh.parseExec(command);
      if (exec === null) return channel.exit(128);
      const code = await runtime.runPromise(
        Ssh.serve(channel, exec, session.env.get("GIT_PROTOCOL")).pipe(
          Effect.provide(repositoryLayer(exec.path)), // same resolution + read/write authz as HTTP
          Effect.provideService(Auth.Requester, requesterForKey(conn)), // -> Auth.Authenticated
        ),
      );
      await channel.exit(code);
    };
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
2. ~~`Ssh.ts` v2 upload-pack and receive-pack, interop-tested against real
   `git`.~~ Done. A test that also runs real `ssh` through `SshServer` belongs
   with step 3.
3. `host/Ssh.ts` on Node, then the Cloudflare `connect()` path.
4. `negotiateV0` if old clients matter.
5. Client: a duplex `Transport` variant (pkt-line stream) so `client/Fetch`
   can dial `git+ssh://` from Worker and CLI hosts through `openTcp`.
