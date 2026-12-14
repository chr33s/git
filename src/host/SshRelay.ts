/**
 * An SSH exec carried as two byte streams, for a host whose SSH front and
 * repository run in different places: a Worker and a Durable Object. The
 * front sends the channel's stdin; the repository side answers with frames —
 * stdout, stderr, and the exit status last.
 *
 * A frame is a kind byte, a big-endian u32 length, and that many bytes.
 */
import type * as Ssh from "../server/Ssh.ts";

const STDOUT = 1;
const STDERR = 2;
const EXIT = 3;

const encoder = new TextEncoder();
const decoder = new TextDecoder();

const frame = (kind: number, payload: Uint8Array): Uint8Array => {
  const out = new Uint8Array(5 + payload.byteLength);
  out[0] = kind;
  new DataView(out.buffer).setUint32(1, payload.byteLength);
  out.set(payload, 5);
  return out;
};

/** What the front tells the repository about an exec. */
export interface Request {
  readonly repo: string;
  readonly service: Ssh.Service;
  /** The key the front's SSH login proved; the repository trusts its front. */
  readonly key: string;
  readonly gitProtocol: string | undefined;
}

/**
 * The repository side: run an exec on a channel whose output becomes frames.
 * Writes wait for the reader, so a slow client slows the exec rather than
 * filling memory.
 */
export const serve = (
  stdin: ReadableStream<Uint8Array>,
  run: (channel: Ssh.Channel) => Promise<number>,
): ReadableStream<Uint8Array> => {
  const { readable, writable } = new TransformStream<Uint8Array, Uint8Array>();
  const writer = writable.getWriter();
  const channel: Ssh.Channel = {
    stdin,
    writeStdout: (data) => writer.write(frame(STDOUT, data)),
    writeStderr: (text) => writer.write(frame(STDERR, encoder.encode(text))),
  };
  void run(channel)
    .catch(() => 1)
    .then(async (code) => {
      await writer.write(frame(EXIT, Uint8Array.of(code & 0xff)));
      await writer.close();
    })
    .catch(() => undefined);
  return readable;
};

/**
 * The front side: write each frame to the SSH channel and resolve to the exit
 * status. A stream that ends without one is a repository that went away: 1.
 */
export const deliver = async (
  frames: ReadableStream<Uint8Array>,
  channel: Pick<Ssh.Channel, "writeStdout" | "writeStderr">,
): Promise<number> => {
  const reader = frames.getReader();
  let pending = new Uint8Array(0);
  try {
    for (;;) {
      while (pending.byteLength >= 5) {
        const length = new DataView(pending.buffer, pending.byteOffset).getUint32(1);
        if (pending.byteLength < 5 + length) break;
        const kind = pending[0];
        const payload = pending.subarray(5, 5 + length);
        pending = pending.subarray(5 + length);
        if (kind === EXIT) return payload[0] ?? 1;
        if (kind === STDOUT) await channel.writeStdout(payload);
        else if (kind === STDERR) await channel.writeStderr(decoder.decode(payload));
      }
      const next = await reader.read();
      if (next.done) return 1;
      const joined = new Uint8Array(pending.byteLength + next.value.byteLength);
      joined.set(pending);
      joined.set(next.value, pending.byteLength);
      pending = joined;
    }
  } finally {
    void reader.cancel().catch(() => undefined);
  }
};
