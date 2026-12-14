# Git over SSH

Status: built end to end: the core seams, the channel handler
(`src/server/Ssh.ts`) with v2 and stateful v0 fetch, the Node and Cloudflare
hosts, and the `ssh://` client. The goal is to serve `git clone ssh://host/repo` and `git push` from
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
   stateless-rpc body reader) cannot parse. `UploadPack.negotiateV0` reads that
   conversation instead (see below).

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
- **Fetch, v2:** sends the advertisement, then repeats `readFrom` → `respond` →
  pipe to stdout until `End`. The negotiation byte budget restarts for each
  command.
- **Fetch, v0:** sends the v0 advertisement, then `UploadPack.negotiateV0`
  runs the stateful conversation `git upload-pack` speaks without
  `--stateless-rpc`:
  - the want list to its flush, answered straight away with the shallow
    boundary when deepening;
  - rounds of haves the server remembers, since clients never resend them;
  - under `multi_ack_detailed`, `ACK <oid> common` for each newly common have,
    `ACK <oid> ready` once `canServe` proves a pack can be cut, and `NAK` to end
    each round. Single-ACK sends one `ACK` at the first common have and `NAK`
    only while there is none;
  - `done`, answered with a bare `ACK <last>` (multi-ack) or `NAK` (nothing
    common), then the pack, multiplexed when side-band was asked for.

  The whole conversation shares one byte budget and one line budget.
  `src/server/NegotiateV0.test.ts` scripts each dialect, since real git always
  takes `multi_ack_detailed`.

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
up-to-date push, and v0 clone, incremental fetch with a negotiation of several
rounds, and shallow clone. It tests the protocol, not SSH.

## Node host (built)

`serve({ ..., ssh: { hostKey, port? } })` in `src/host/Node.ts` also listens for
SSH on `hostname`; `Server.sshPort` is the bound port. `hostKey` is OpenSSH
private key text. Persist it, because clients pin it on first connect.

- **One `SshServer` per TCP connection** (`src/host/SshFront.ts`, shared with
  the Worker; `src/host/Ssh.node.ts` is the Node TCP listener).
  `@chr33s/ssh`'s `onAuth` is not told which connection it answers for, so a
  per-connection server is how an exec knows the key its connection proved.
  Only `publickey` is accepted. Any key whose signature verifies logs in.
- **Authorization per exec.** The exec's path resolves through `routeOf`, like
  an HTTP URL. Admission leases apply. `Auth.authenticate({ key, capability })`
  runs the same membership check as HTTP, with the capability from
  `Auth.serviceCapability` (`repo.read`, or `source.push`/`source.delete`).
  The key is the signer and `envelope` is `null`. A refusal is an `ERR` line;
  git prints, e.g., `remote error: SHA256:… is not a member of this repository`.
- **Same repository state as HTTP.** Each repository's layers are built once
  and shared by the router and SSH, because two builds would be two stores over
  one directory. A push holds the repository gate for the whole exec, as the
  HTTP receive-pack handler does. A fetch is registered as a delivery: `gc`
  waits for it, writers do not.

`src/host/Ssh.interop.test.ts` drives stock git through the real OpenSSH client:

- push and clone on a repository with no genesis under anonymous writes;
- a hub repository where a member's key pushes and clones while an ungranted
  key is refused by name;
- a non-git exec refused.

`git+ serve --ssh-port --ssh-host-key` (or `GIT_SSH_PORT`,
`GIT_SSH_HOST_KEY_FILE`) and the standalone entry turn it on. HTTP's
`GIT_HTTP_DEADLINE_MS` interrupts an exec that outlives it; the interop suite
checks this with a stalled v2 client. See
[operations](operations.md#node-ssh).

## Cloudflare host (built)

The repository is named only by the exec, after login, so SSH ends in the
Worker's `connect()` handler (`SshFront.handle`, the same code Node runs). Each
exec is relayed to the repository's Durable Object over a private RPC method,
`ssh(request, stdin)`. The method returns frames (`src/host/SshRelay.ts`: a
kind byte, a u32 length, the bytes) carrying stdout, stderr and the exit status
last. The public `fetch` path can't carry this: the Worker forwards arbitrary
`/:repo/*` there, so a header claiming a proven key could be forged. RPC is
reachable only through the binding.

In the deployed DO (`src/host/Cloudflare.ts`) an exec takes the same steps as
an HTTP request:

- provisioning;
- `Auth.authenticate({ key })`;
- the backup fence's lease;
- `admit`'s capacity and deadline (adapted, since `admit` speaks `Response`);
- for a push, `mutate`, so the refs snapshot is invalidated and republished
  before the exec reports success;
- for a fetch, registration as a delivery, so `gc` waits for it.

`src/git/Durable.ts`, the integration twin, has the same `connect()` and `ssh`
method in plain workerd form. `src/git/Ssh.integration.ts` drives it under real
workerd: stock git through the real OpenSSH client, over a TCP port the
harness opens into `connect()`. It covers push, v2 clone and incremental fetch,
and a v0 clone. The Alchemy Worker and DO are typechecked and pass the
bundle tests, but no test runs them: the harness runs the twin, and Spectrum
needs a deployment. Configuration is in
[operations](operations.md#cloudflare-ssh).

## Client (built)

`Fetch.fetchRepository` and `Push.push` accept `ssh://[user@]host[:port]/path`.
The published library still depends on nothing but `effect`: `client/Ssh.ts`
defines `SshTransport`, a port the host fills with
`exec(target, command, env) → { stdin, stdout, close }`, the way
`client/Transport` supplies `fetch`. Without it, `ssh://` fails with `Invalid`.
Browsers cannot open TCP, so they never get it.

- **Fetch** is protocol v2 on one `git-upload-pack` exec: `ls-refs` (with
  symrefs, so `HEAD`'s branch is stated, not guessed), probes for hidden
  namespaces, then `fetch` rounds of up to 32 haves (repeated each round, since
  v2 is stateless) until `ready` or `done`. The side-band packfile goes into
  `Pack.unpack`. `fetchRepository` now runs over a small `Remote` interface
  with HTTP and SSH implementations, so ref selection and updates are shared.
- **Push** is v0 receive-pack, mirroring HTTP's two requests: `discover` is one
  exec (the advertisement, to its flush), and `receivePack` a second (the
  advertisement consumed, the commands and pack written, stdin closed, the
  report read on the same stream). A ref moved between the two is caught by the
  server's compare-and-swap, as over HTTP.
- **Node** fills the port with `src/host/SshClient.node.ts`: `@chr33s/ssh` over
  a TCP socket, an OpenSSH private key, and host keys pinned by `SHA256:`
  fingerprint. An unpinned host is refused; there is no trust on first use.

`src/host/SshClient.interop.test.ts` runs the client against real
`git upload-pack`/`receive-pack` (an in-test `SshServer` that execs the
binaries) and against the Node host. It covers clone, incremental fetch,
shallow fetch with its boundary, the unpinned-host refusal, push with `fsck
--strict` on the result, and delete.

**Registered remotes.** A remote registered with an `ssh://` URL carries its
login key in `key` (write-only, as before) and pins its host keys in
`host_keys`. Registration refuses an `ssh://` remote that lacks either, a
password in the URL, or host keys on an `https://` remote. `Sync` (the `fetch`
and `pull` API verbs), the `push` verb and `Sending` (standing `push`/`mirror`
forwarding) pass those credentials through. `Sync.fetchFrom` now runs over
`Fetch.openRemote`, so it negotiates on both transports. The Node host provides
the transport to API requests and to background forwarding. It dials under
HTTP egress's address policy, so private and loopback destinations are refused
unless `GIT_EGRESS_ALLOW_LOOPBACK` allows loopback.

`src/host/SshRemote.interop.test.ts` runs two Node hosts. One registers the
other's SSH address, fetches through the JSON API, and forwards pushes to an
`ssh://` mirror.

**Workers.** `src/host/SshClient.cloudflare.ts` dials over `cloudflare:sockets`
through the same `SshClient` core as Node (`src/host/SshClient.ts`). Workers
cannot pin a checked DNS answer to a socket, so, as for HTTP, outbound SSH is an
operator allowlist: `GIT_EGRESS_TRUSTED_SSH`, exact `host` or `host:port` names,
no addresses or localhost, and nothing allowed by default. The deployed DO
provides it to the router and to `Sending`. `src/git/Ssh.integration.ts` proves
it under real workerd against the twin, which reads a harness-only allowlist
because a local test can only reach loopback. The twin fetches a registered
`ssh://` remote that is real `git upload-pack`, and is refused at a destination
the list does not name.

**CLI.** `git+ server remote add --key <file> --host-keys <SHA256:…,…>`
registers an `ssh://` remote. The key is read from disk, never taken as an
argument, and must be Ed25519, the one key type the registry parses.

## Order

1. ~~Seams 1–4 with no behaviour change; the HTTP suites stay green.~~ Done.
2. ~~`Ssh.ts` v2 upload-pack and receive-pack, interop-tested against real
   `git`.~~ Done. A test that also runs real `ssh` through `SshServer` belongs
   with step 3.
3. ~~SSH on the Node host, with CLI configuration and a per-exec deadline;
   then the Cloudflare `connect()` path.~~ Done; Cloudflare needs staging
   verification behind a Spectrum application.
4. ~~`negotiateV0`: stateful v0 fetch.~~ Done.
5. ~~Client: `ssh://` fetch and push through an `SshTransport` port, and
   registered `ssh://` remotes on Node and Workers, with CLI registration.~~
   Done.
