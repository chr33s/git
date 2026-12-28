/**
 * One object out of a packfile, by byte offset.
 *
 * `Pack.ts` reads a pack front to back, which is what the wire needs. Storage
 * needs the other shape: given an offset from the `.idx`, produce that one
 * object and read nothing else. Without this a pack can only be transport, so
 * every object has to be exploded to a loose file on arrival — which is what
 * the backends did before, and why a repository was one filesystem entry (or
 * one R2 key) per object.
 *
 * Nothing here holds the pack. `Inflate.ts` is pull-based and pushes back what
 * it did not consume, so a zlib stream ends exactly where it ends and the
 * reader stops asking for windows — a 2 GiB pack costs a couple of reads to
 * pull a small blob out of the middle of it.
 */
import { Result } from "effect";

import { bytesToHex } from "./Format.ts";
import { type ByteSource, inflate, InflateError, MAX_INFLATED } from "./Inflate.ts";
import { PackCorrupt } from "./Error.ts";
import { applyDelta } from "./Pack.ts";
import type { ObjectType, Oid, RawObject } from "./Store.ts";

/** Keyed by the pack's type code, which is why lookups can miss. */
const CODE_TYPES = new Map<number, ObjectType>([
  [1, "commit"],
  [2, "tree"],
  [3, "blob"],
  [4, "tag"],
]);
const OFS_DELTA = 6;
const REF_DELTA = 7;

/**
 * 64 KiB: large enough that most objects arrive in one read, small enough
 * that pulling a small object out of a huge pack stays cheap. The reader
 * asks for more only when zlib says it needs it.
 */
const WINDOW = 64 * 1024;

/**
 * Random access to a pack's bytes. A file descriptor satisfies it with
 * `read(2)`; R2 satisfies it with a range GET, which is the reason the port
 * is offsets rather than a buffer.
 */
export interface PackSource {
  readonly size: number;
  /** Bytes `[offset, offset + length)`; may return fewer at the end. */
  readonly read: (offset: number, length: number) => Promise<Uint8Array>;
}

/**
 * How to inflate one object's bytes.
 *
 * A seam, because the portable decoder in `Inflate.ts` is the only one a
 * browser can have and it is 52x slower than the platform's own: reading a
 * packed repository spent a third of its CPU there. `Inflate.zlib.ts` is what
 * node and workerd pass; nothing passed means the portable one, which is what
 * the browser and the tests get.
 *
 * The contract is narrower than `Inflate.ts`'s: decode one zlib stream from
 * the front of the source, and no promise about reporting where it ended.
 * That is what lets a native decompressor satisfy it — see `Inflate.zlib.ts`.
 */
export type PackInflate = (source: ByteSource, limit?: number) => Promise<Uint8Array>;

/** A pack in memory, for tests and for backends whose packs are small. */
export const bufferSource = (bytes: Uint8Array): PackSource => ({
  size: bytes.length,
  read: (offset, length) => Promise.resolve(bytes.subarray(offset, offset + length)),
});

const corrupt = (reason: string, offset: number) => new PackCorrupt({ reason, offset });

/**
 * A `ByteSource` over a window of the pack, extending only when asked.
 *
 * `primed` is the tail of the window the header was parsed from: re-reading
 * those bytes would work but would double the reads for every small object,
 * which is most of them.
 */
const windowed = (
  source: PackSource,
  start: number,
  primed: Uint8Array,
  signal?: AbortSignal,
): ByteSource => {
  let position = start;
  const pending: Uint8Array[] = primed.length > 0 ? [primed] : [];

  return {
    next: async () => {
      signal?.throwIfAborted();
      const held = pending.shift();
      if (held !== undefined) return held;
      if (position >= source.size) return null;
      const chunk = await source.read(position, Math.min(WINDOW, source.size - position));
      signal?.throwIfAborted();
      if (chunk.length === 0) return null;
      position += chunk.length;
      return chunk;
    },
    pushBack: (bytes) => {
      if (bytes.length > 0) pending.unshift(bytes);
    },
  };
};

/** As `Pack.ts`'s bound of the same name; a pack at rest gets the same reading. */
const MAX_SIZE_SHIFT = 56;
const MAX_OFFSET_BYTES = 8;

interface Header {
  readonly code: number;
  readonly size: number;
  /** How many bytes the header itself occupied. */
  readonly length: number;
  /** ofs-delta: how far back the base lies. ref-delta: its oid. */
  readonly baseOffset?: number;
  readonly baseOid?: Oid;
}

const parseHeader = (bytes: Uint8Array, at: number): Header => {
  let position = 0;
  const byte = () => {
    const value = bytes[position];
    if (value === undefined) throw corrupt("object header runs past the window", at);
    position++;
    return value;
  };

  let current = byte();
  const code = (current >> 4) & 0x7;
  let size = current & 0x0f;
  let shift = 4;
  while (current & 0x80) {
    // Bounded, as the transport reader's is: past this the `2 ** shift` term
    // leaves the safe-integer range and `size` becomes `Infinity`, which is
    // then handed to the decoder as its output limit and compared against the
    // inflated length — a number that satisfies neither test.
    if (shift > MAX_SIZE_SHIFT) throw corrupt("object size varint is too long", at);
    current = byte();
    size += (current & 0x7f) * 2 ** shift;
    shift += 7;
  }

  if (code === OFS_DELTA) {
    current = byte();
    let distance = current & 0x7f;
    let read = 1;
    while (current & 0x80) {
      if (read > MAX_OFFSET_BYTES) throw corrupt("ofs-delta offset varint is too long", at);
      current = byte();
      distance = (distance + 1) * 128 + (current & 0x7f);
      read++;
    }
    if (distance <= 0 || distance > at) {
      throw corrupt("ofs-delta base offset is out of range", at);
    }
    return { code, size, length: position, baseOffset: at - distance };
  }

  if (code === REF_DELTA) {
    const hex = bytesToHex(bytes.subarray(position, position + 20));
    if (hex.length !== 40) throw corrupt("ref-delta base oid runs past the window", at);
    // SAFETY: the length check above proved the window held all 20 base-oid
    // bytes, and hex-encoding them yields exactly the 40 lowercase hex
    // characters an oid is.
    const oid = hex as Oid;
    position += 20;
    return { code, size, length: position, baseOid: oid };
  }

  return { code, size, length: position };
};

/** A ref-delta's storage dependency, without inflating either object. */
export const refDeltaBaseAt = async (source: PackSource, offset: number): Promise<Oid | null> => {
  if (offset < 0 || offset >= source.size) throw corrupt("offset outside the pack", offset);
  // A bounded size header plus the twenty-byte base id fits within 64 bytes.
  const bytes = await source.read(offset, Math.min(64, source.size - offset));
  return parseHeader(bytes, offset).baseOid ?? null;
};

/**
 * The object at `offset`, deltas resolved.
 *
 * `resolveBase` is how a ref-delta finds a base this pack does not contain —
 * another pack, or a loose object. A pack git wrote is self-contained, but one
 * that arrived over the wire as a thin pack is not, and the caller is the only
 * one that knows where else to look.
 */
export const readAt = async (
  source: PackSource,
  offset: number,
  resolveBase: (oid: Oid, depth: number) => Promise<RawObject | null>,
  depth = 0,
  decode: PackInflate = inflate,
  // Backends may not cancel an in-flight range, but no later read, inflate,
  // or delta application should continue after its caller is interrupted.
  signal?: AbortSignal,
  options?: {
    readonly maxObjectBytes?: number;
    readonly validOffsets?: ReadonlySet<number>;
  },
): Promise<RawObject> => {
  signal?.throwIfAborted();
  // A delta chain is bounded in every pack git produces; an unbounded one is
  // a cycle, and following it would hang rather than fail.
  if (depth > 64) throw corrupt("delta chain deeper than 64", offset);
  if (offset < 0 || offset >= source.size) throw corrupt("offset outside the pack", offset);
  const maxObjectBytes = options?.maxObjectBytes ?? MAX_INFLATED;

  const window = await source.read(offset, Math.min(WINDOW, source.size - offset));
  signal?.throwIfAborted();
  const header = parseHeader(window, offset);
  if (header.size > maxObjectBytes) {
    throw corrupt(`object declares ${header.size} bytes, exceeding ${maxObjectBytes}`, offset);
  }

  if (header.code === OFS_DELTA || header.code === REF_DELTA) {
    if (
      header.baseOffset !== undefined &&
      options?.validOffsets !== undefined &&
      !options.validOffsets.has(header.baseOffset)
    ) {
      throw corrupt("ofs-delta base offset is not a pack entry boundary", offset);
    }
    // Resolve the base BEFORE inflating this entry's delta so we do not hold
    // every delta buffer in a deep chain resident in memory at once.
    const base =
      header.baseOffset !== undefined
        ? await readAt(source, header.baseOffset, resolveBase, depth + 1, decode, signal, options)
        : await resolveBase(header.baseOid!, depth + 1);
    signal?.throwIfAborted();
    if (base === null) throw corrupt(`delta base ${header.baseOid} is nowhere`, offset);

    let data: Uint8Array;
    try {
      data = await decode(
        windowed(source, offset + window.length, window.subarray(header.length), signal),
        Math.min(header.size + 1, maxObjectBytes + 1),
      );
    } catch (error) {
      throw error instanceof InflateError ? corrupt(error.reason, offset) : error;
    }
    signal?.throwIfAborted();

    const applied = applyDelta(base.data, data, maxObjectBytes);
    if (Result.isFailure(applied)) throw applied.failure;
    return { type: base.type, data: applied.success };
  }

  let data: Uint8Array;
  try {
    data = await decode(
      windowed(source, offset + window.length, window.subarray(header.length), signal),
      Math.min(header.size + 1, maxObjectBytes + 1),
    );
  } catch (error) {
    throw error instanceof InflateError ? corrupt(error.reason, offset) : error;
  }
  signal?.throwIfAborted();

  const type = CODE_TYPES.get(header.code);
  if (type === undefined) throw corrupt(`unknown object type ${header.code}`, offset);
  if (data.length !== header.size) {
    throw corrupt(`header says ${header.size} bytes, inflated to ${data.length}`, offset);
  }
  return { type, data };
};
