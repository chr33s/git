/**
 * `git-upload-pack` and `git-receive-pack` on one duplex channel: an SSH
 * exec, or anything shaped like one. The channel is the whole session —
 * advertisement, then requests, until a bare flush (fetch) or the report
 * (push). No SSH library here: the host owns the server, maps the exec's path
 * to a `Repository`, and supplies the requester.
 *
 * Fetch speaks v2 (one stateless command after another) or v0 (one stateful
 * negotiation, `UploadPack.negotiateV0`), whichever `GIT_PROTOCOL` asks for.
 */
import { Effect, Stream } from "effect";

import {
  ChannelClosed,
  type GitError,
  RequestLimitExceeded,
  StorageFailure,
} from "../git/Error.ts";
import { pkt, PktReader } from "../git/Pkt.ts";
import * as Protocol from "./Protocol.ts";
import * as RequestBody from "./RequestBody.ts";
import * as RequestLimits from "./RequestLimits.ts";
import * as UploadPack from "./UploadPack.ts";

/** What this needs of an SSH session channel; `@chr33s/ssh`'s `ServerChannel` fits. */
export interface Channel {
  readonly stdin: ReadableStream<Uint8Array>;
  writeStdout(data: Uint8Array): Promise<void>;
  writeStderr(data: string): Promise<void>;
}

export type Service = "git-upload-pack" | "git-receive-pack";

export interface Exec {
  readonly service: Service;
  readonly path: string;
}

/** Git quotes the path with `sq_quote`: `'` becomes `'\''` and `!` becomes `'\!'`. */
const EXEC = /^(git-upload-pack|git-receive-pack) '((?:[^']|'\\[!']')*)'$/;

/** `git-upload-pack '/a/b.git'` as an `Exec`; anything else is not a git command. */
export const parseExec = (command: string): Exec | null => {
  const match = EXEC.exec(command);
  const service = match?.[1];
  const quoted = match?.[2];
  if ((service !== "git-upload-pack" && service !== "git-receive-pack") || quoted === undefined) {
    return null;
  }
  return { service, path: quoted.replace(/'\\([!'])'/g, "$1") };
};

/**
 * Refuse an exec before anything else is said: an `ERR` pkt-line, which git
 * prints as `remote error: <reason>`. Resolves to the exit status.
 */
export const refuse = async (channel: Channel, reason: string): Promise<number> => {
  await channel.writeStdout(pkt(`ERR ${reason}\n`)).catch(() => undefined);
  return 1;
};

/** The version a client asked for in `GIT_PROTOCOL`, which SSH carries as an env request. */
export const versionOf = (gitProtocol: string | undefined): 0 | 2 =>
  (gitProtocol ?? "").split(":").some((value) => value.trim() === "version=2") ? 2 : 0;

const write = (channel: Channel, bytes: Uint8Array) =>
  Effect.tryPromise({
    try: () => channel.writeStdout(bytes),
    catch: (cause) => new ChannelClosed({ cause }),
  });

const pipe = (channel: Channel, body: ReadableStream<Uint8Array> | null) =>
  body === null
    ? Effect.void
    : Stream.fromReadableStream({
        evaluate: () => body,
        onError: (cause) => new StorageFailure({ operation: "Ssh.respond", path: "", cause }),
      }).pipe(Stream.runForEach((chunk) => write(channel, chunk)));

/** The channel's input, its reader cancelled when the session's scope closes. */
const input = Effect.fnUntraced(function* (channel: Channel) {
  const reader = yield* Effect.acquireRelease(
    Effect.sync(() => channel.stdin.getReader()),
    (reader) =>
      Effect.sync(() => {
        void reader.cancel().catch(() => undefined);
        reader.releaseLock();
      }),
  );
  return (async function* (): AsyncIterable<Uint8Array> {
    for (;;) {
      const next = await reader.read();
      if (next.done) return;
      yield next.value;
    }
  })();
});

/** A byte ceiling that restarts per request, so a session is not charged as one body. */
const metered = (source: AsyncIterable<Uint8Array>, limit: number, budget: string) => {
  let used = 0;
  return {
    reset: () => {
      used = 0;
    },
    source: (async function* () {
      for await (const chunk of source) {
        used += chunk.byteLength;
        if (used > limit) throw new RequestLimitExceeded({ budget, limit });
        yield chunk;
      }
    })(),
  };
};

const advertise = (service: Service, version: 0 | 2) =>
  service === "git-upload-pack" && version === 2
    ? UploadPack.advertiseLines(2)
    : Protocol.advertiseLines(service);

const fetch = Effect.fnUntraced(function* (
  channel: Channel,
  stdin: AsyncIterable<Uint8Array>,
  version: 0 | 2,
) {
  const options = yield* Protocol.uploadOptions;
  const limits = options.limits ?? UploadPack.defaultLimits;
  const meter = metered(stdin, limits.negotiationBytes, "negotiation bytes");
  const reader = new PktReader(meter.source);
  // v0 is one stateful negotiation, so the whole of it is one budget.
  if (version === 0) {
    return yield* UploadPack.negotiateV0(reader, (bytes) => write(channel, bytes), options);
  }
  for (;;) {
    meter.reset();
    const command = yield* UploadPack.readFrom(reader, 2, "stream", limits);
    if (command._tag === "End") return;
    yield* pipe(channel, (yield* UploadPack.respond(command, options)).body);
  }
});

const push = Effect.fnUntraced(function* (channel: Channel, stdin: AsyncIterable<Uint8Array>) {
  const limits = yield* RequestLimits.current;
  const report = yield* Protocol.receive(
    RequestBody.limited(stdin, limits.receiveBytes, "receive-pack bytes"),
    "stream",
  );
  if (report !== null) yield* write(channel, report);
});

const describe = (error: GitError | ChannelClosed): string => {
  switch (error._tag) {
    case "Invalid":
    case "PackCorrupt":
      return error.reason;
    case "RequestLimitExceeded":
      return `${error.budget} exceeds ${error.limit}`;
    case "HookRejected":
      return error.message;
    default:
      return error._tag;
  }
};

/**
 * Serve one exec; the exit status is the result. A failure before the
 * advertisement is an `ERR` pkt-line, which git prints as `remote error`.
 * After it, the stream is mid-protocol, so the reason goes to stderr.
 */
export const serve = Effect.fn("Ssh.serve")(function* (
  channel: Channel,
  exec: Exec,
  gitProtocol: string | undefined,
) {
  const version = versionOf(gitProtocol);
  const lines = yield* advertise(exec.service, version).pipe(Effect.result);
  if (lines._tag === "Failure") {
    yield* write(channel, pkt(`ERR ${describe(lines.failure)}\n`)).pipe(Effect.ignore);
    return 1;
  }
  for (const line of lines.success) yield* write(channel, line);

  const stdin = yield* input(channel);
  return yield* (
    exec.service === "git-upload-pack" ? fetch(channel, stdin, version) : push(channel, stdin)
  ).pipe(
    Effect.as(0),
    Effect.catch((error) =>
      error._tag === "ChannelClosed"
        ? Effect.succeed(1)
        : Effect.tryPromise(() => channel.writeStderr(`error: ${describe(error)}\n`)).pipe(
            Effect.ignore,
            Effect.as(1),
          ),
    ),
  );
}, Effect.scoped);
