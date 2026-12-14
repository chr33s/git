/**
 * The client half of git over SSH: protocol v2 `ls-refs` and `fetch` on one
 * `git-upload-pack` exec.
 *
 * No SSH library here. `SshTransport` is the port a host fills, the way
 * `Transport` supplies `fetch`: it opens an exec on a remote and hands back
 * its stdin and stdout. The Node host fills it with `@chr33s/ssh`; a browser,
 * which cannot open TCP, does not, and `ssh://` fails there with `Invalid`.
 */
import { Context, Effect, Option, Schema } from "effect";

import { Invalid, PackCorrupt } from "../git/Error.ts";
import { BAND, DELIM, FLUSH, pkt, PktReader } from "../git/Pkt.ts";
import { isOid, type Oid } from "../git/Store.ts";

const decoder = new TextDecoder();

/** Where an `ssh://` URL points. */
export interface Target {
  readonly host: string;
  readonly port: number;
  readonly user: string | undefined;
  readonly path: string;
}

/** One exec on a remote. */
export interface Session {
  readonly stdin: WritableStream<Uint8Array>;
  readonly stdout: ReadableStream<Uint8Array>;
  readonly close: () => Promise<void>;
}

/** What a caller logs in with, per remote — SSH's `token`. */
export interface Credentials {
  /** OpenSSH private key text. */
  readonly identity: string;
  /** `SHA256:…` fingerprints of the host keys to accept; nothing else is trusted. */
  readonly hostKeys: ReadonlyArray<string>;
}

/** Hosts that can dial SSH provide this. */
export class SshTransport extends Context.Service<
  SshTransport,
  {
    readonly exec: (
      target: Target,
      command: string,
      env: Readonly<Record<string, string>>,
      credentials: Credentials,
    ) => Promise<Session>;
  }
>()("client/SshTransport") {}

const unreachable = (reason: string) => new Invalid({ field: "remote", reason });

/** `ssh://[user@]host[:port]/path`, or `null` for any other URL. */
export const targetOf = (url: string): Target | null => {
  if (!url.startsWith("ssh://")) return null;
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    return null;
  }
  if (parsed.hostname === "" || parsed.pathname === "" || parsed.pathname === "/") return null;
  return {
    host: parsed.hostname.replace(/^\[|\]$/g, ""),
    port: parsed.port === "" ? 22 : Number(parsed.port),
    user: parsed.username === "" ? undefined : decodeURIComponent(parsed.username),
    path: decodeURIComponent(parsed.pathname),
  };
};

/** The remote command, quoted as git's `sq_quote` does. */
export const command = (service: "git-upload-pack" | "git-receive-pack", path: string) =>
  `${service} '${path.replace(/'/g, "'\\''").replace(/!/g, "'\\!'")}'`;

/** A remote ref from `ls-refs`. */
export interface LsRef {
  readonly oid: Oid;
  readonly name: string;
  /** For `HEAD`: the ref it points at, when the remote says. */
  readonly symref: string | undefined;
}

/** What a v2 fetch response carried before its pack. */
interface PackPrelude {
  readonly shallow: ReadonlyArray<Oid>;
  readonly unshallow: ReadonlyArray<Oid>;
}

/** Run a step of a conversation; framing failures stay `PackCorrupt`. */
export const step = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({
    try: run,
    catch: (cause) =>
      Schema.is(PackCorrupt)(cause) || Schema.is(Invalid)(cause)
        ? cause
        : unreachable(String(cause)),
  });

/**
 * One exec of a git service on the remote an `ssh://` URL names, closed with
 * the scope. Its stdout is read through one `PktReader`, so nothing read ahead
 * is lost between the advertisement and what follows it.
 */
export const connect = Effect.fn("Ssh.connect")(function* (
  url: string,
  service: "git-upload-pack" | "git-receive-pack",
  credentials: Credentials | undefined,
  env: Readonly<Record<string, string>> = {},
) {
  const target = targetOf(url);
  if (target === null) return yield* unreachable(`not an ssh:// URL: ${url}`);
  if (credentials === undefined) {
    return yield* unreachable("an ssh:// remote needs a key and pinned host keys");
  }
  const transport = yield* Effect.serviceOption(SshTransport);
  if (Option.isNone(transport)) {
    return yield* unreachable("this host cannot open ssh:// remotes");
  }
  const session = yield* Effect.acquireRelease(
    Effect.tryPromise({
      try: () => transport.value.exec(target, command(service, target.path), env, credentials),
      catch: (cause) => unreachable(`cannot reach ${target.host}: ${String(cause)}`),
    }),
    (session) => Effect.promise(() => session.close().catch(() => undefined)),
  );
  return {
    writer: session.stdin.getWriter(),
    reader: new PktReader(chunks(session.stdout)),
  };
});

/**
 * An open v2 upload-pack conversation: the advertisement read, then commands
 * written and their responses read on the same stream.
 */
export const open = Effect.fn("Ssh.open")(function* (
  url: string,
  credentials: Credentials | undefined,
) {
  const { reader, writer } = yield* connect(url, "git-upload-pack", credentials, {
    GIT_PROTOCOL: "version=2",
  });

  const capabilities = new Set<string>();
  yield* step(async () => {
    const first = await reader.next();
    if (first === "eof") throw new Error("remote closed before advertising");
    if (first === "flush" || first === "delim" || first === "end") {
      throw new Error("remote sent no advertisement");
    }
    const line = text(first);
    if (line.startsWith("ERR ")) throw unreachable(`remote error: ${line.slice(4)}`);
    if (line !== "version 2") throw unreachable("remote does not speak protocol v2");
    for (;;) {
      const item = await reader.next();
      if (item === "flush" || item === "eof") return;
      if (item === "delim" || item === "end") continue;
      capabilities.add(text(item));
    }
  });

  const send = (lines: ReadonlyArray<Uint8Array>) => step(() => writer.write(concat(lines)));

  /** Refs, optionally limited to `prefixes`; `HEAD` carries its symref target. */
  const lsRefs = (prefixes: ReadonlyArray<string>) =>
    Effect.gen(function* () {
      yield* send([
        pkt("command=ls-refs\n"),
        DELIM,
        pkt("symrefs\n"),
        ...prefixes.map((prefix) => pkt(`ref-prefix ${prefix}\n`)),
        FLUSH,
      ]);
      return yield* step(async () => {
        const refs: LsRef[] = [];
        for (;;) {
          const item = await reader.next();
          if (item === "flush" || item === "eof" || item === "end") return refs;
          if (item === "delim") continue;
          const [oid = "", name = "", ...attributes] = text(item).split(" ");
          const target = attributes.find((value) => value.startsWith("symref-target:"));
          if (isOid(oid) && name.length > 0) {
            refs.push({ oid, name, symref: target?.slice("symref-target:".length) });
          }
        }
      });
    });

  /**
   * Negotiate and return the pack: rounds of haves until the remote is
   * `ready` or the offer runs out, then `done`. v2 is stateless, so every
   * round repeats the haves before it, bounded by the caller's offer.
   */
  const fetchPack = (input: {
    readonly wants: ReadonlyArray<Oid>;
    readonly haves: ReadonlyArray<Oid>;
    readonly shallow: ReadonlyArray<Oid>;
    readonly depth: number | undefined;
    readonly perRound: number;
  }) =>
    Effect.gen(function* () {
      const request = (haves: ReadonlyArray<Oid>, done: boolean) => [
        pkt("command=fetch\n"),
        DELIM,
        pkt("no-progress\n"),
        ...input.wants.map((oid) => pkt(`want ${oid}\n`)),
        ...input.shallow.map((oid) => pkt(`shallow ${oid}\n`)),
        ...(input.depth === undefined ? [] : [pkt(`deepen ${input.depth}\n`)]),
        ...haves.map((oid) => pkt(`have ${oid}\n`)),
        ...(done ? [pkt("done\n")] : []),
        FLUSH,
      ];

      let offered = 0;
      while (offered < input.haves.length) {
        offered = Math.min(offered + input.perRound, input.haves.length);
        yield* send(request(input.haves.slice(0, offered), false));
        // `acknowledgments`, then either a flush (keep going) or, after
        // `ready`, a delimiter and the rest of the response with the pack.
        const ready = yield* step(() => acknowledgments(reader));
        if (ready)
          return { ...(yield* step(() => packResponse(reader))), bytes: packBytes(reader) };
      }
      yield* send(request(input.haves.slice(0, offered), true));
      return { ...(yield* step(() => packResponse(reader))), bytes: packBytes(reader) };
    });

  return {
    capabilities,
    lsRefs,
    fetchPack,
    /** End the conversation: a flush where the next command would start. */
    end: () => send([FLUSH]).pipe(Effect.ignore),
  };
});

/** Whether the acknowledgments section said `ready`; consumes through its end. */
const acknowledgments = async (reader: PktReader): Promise<boolean> => {
  const header = await reader.next();
  if (header === "eof") throw new Error("remote closed during negotiation");
  if (header === "flush" || header === "delim" || header === "end") {
    throw new PackCorrupt({ reason: "fetch response has no acknowledgments" });
  }
  if (text(header) !== "acknowledgments") {
    throw new PackCorrupt({ reason: `unexpected section '${text(header).slice(0, 40)}'` });
  }
  let ready = false;
  for (;;) {
    const item = await reader.next();
    if (item === "flush") return false;
    if (item === "delim") {
      if (!ready) throw new PackCorrupt({ reason: "pack section without ready" });
      return true;
    }
    if (item === "eof" || item === "end") throw new Error("remote closed during negotiation");
    if (text(item) === "ready") ready = true;
  }
};

/**
 * The sections before `packfile`: shallow-info is kept, the rest skipped.
 * Leaves the reader at the first packfile line.
 */
const packResponse = async (reader: PktReader): Promise<PackPrelude> => {
  const shallow: Oid[] = [];
  const unshallow: Oid[] = [];
  let section = "";
  for (;;) {
    const item = await reader.next();
    if (item === "eof" || item === "flush" || item === "end") {
      throw new PackCorrupt({ reason: "fetch response ended before its packfile" });
    }
    if (item === "delim") {
      section = "";
      continue;
    }
    const line = text(item);
    if (section === "") {
      if (line === "packfile") return { shallow, unshallow };
      section = line;
      continue;
    }
    if (section === "shallow-info") {
      const [kind, oid = ""] = line.split(" ");
      if (!isOid(oid)) continue;
      if (kind === "shallow") shallow.push(oid);
      if (kind === "unshallow") unshallow.push(oid);
    }
  }
};

/** Band 1 of the packfile section, until its flush; band 3 is the remote's error. */
const packBytes = async function* (reader: PktReader): AsyncIterable<Uint8Array> {
  for (;;) {
    const item = await reader.next();
    if (item === "flush" || item === "end") return;
    if (item === "eof") throw new PackCorrupt({ reason: "pack stream ended before its flush" });
    if (item === "delim" || item.byteLength === 0) continue;
    const band = item[0];
    if (band === BAND.pack) yield item.subarray(1);
    else if (band === BAND.error) {
      throw unreachable(`remote error: ${decoder.decode(item.subarray(1)).trim()}`);
    }
  }
};

const text = (payload: Uint8Array): string => decoder.decode(payload).replace(/\n$/, "");

const concat = (parts: ReadonlyArray<Uint8Array>): Uint8Array => {
  const out = new Uint8Array(parts.reduce((total, part) => total + part.byteLength, 0));
  let at = 0;
  for (const part of parts) {
    out.set(part, at);
    at += part.byteLength;
  }
  return out;
};

const chunks = async function* (stream: ReadableStream<Uint8Array>): AsyncIterable<Uint8Array> {
  const reader = stream.getReader();
  try {
    for (;;) {
      const next = await reader.read();
      if (next.done) return;
      yield next.value;
    }
  } finally {
    reader.releaseLock();
  }
};
