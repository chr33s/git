/** The protocol seams a duplex transport (git over SSH) reads through. */
import assert from "node:assert/strict";
import { describe, it } from "@effect/vitest";
import { Effect, Layer, Schema, Stream } from "effect";

import { RequestLimitExceeded } from "../git/Error.ts";
import { EMPTY_TREE_OID, concatBytes, type Signature } from "../git/Format.ts";
import { stores } from "../git/Memory.ts";
import { DELIM, FLUSH, pkt, PktReader } from "../git/Pkt.ts";
import * as GitRepository from "../git/Repository.ts";
import { Repository } from "../git/Repository.ts";
import { RefStore, type Oid } from "../git/Store.ts";
import * as Policy from "./Policy.ts";
import * as Protocol from "./Protocol.ts";
import * as RequestBody from "./RequestBody.ts";
import * as UploadPack from "./UploadPack.ts";

const live = GitRepository.layer.pipe(
  Layer.provide(GitRepository.hooksNoop),
  Layer.provideMerge(stores),
  Layer.provideMerge(Policy.anonymousWrites(true)),
);

const decoder = new TextDecoder();
const ZERO = "0".repeat(40);
const A = "a".repeat(40);
const alice: Signature = {
  name: "Alice",
  email: "alice@example.com",
  at: new Date(1_700_000_000_000),
  offset: 0,
};

/** A duplex peer: sends `parts`, then holds its side open forever. */
const heldOpen = (...parts: ReadonlyArray<Uint8Array>): AsyncIterable<Uint8Array> =>
  (async function* () {
    yield concatBytes([...parts]);
    await new Promise<never>(() => {});
  })();

/** Ends after `parts`, as a client that closes its side does. */
const closing = (...parts: ReadonlyArray<Uint8Array>): AsyncIterable<Uint8Array> =>
  (async function* () {
    yield concatBytes([...parts]);
  })();

describe("UploadPack.readFrom", () => {
  it.effect("reads consecutive v2 commands through one reader, then a bare flush ends", () =>
    Effect.gen(function* () {
      // One chunk, so the second command and the flush sit in the reader's
      // read-ahead after the first: a reader per request would drop them.
      const reader = new PktReader(
        heldOpen(
          pkt("command=ls-refs\n"),
          DELIM,
          pkt("ref-prefix refs/heads/\n"),
          FLUSH,
          pkt("command=fetch\n"),
          DELIM,
          pkt(`want ${A}\n`),
          pkt("done\n"),
          FLUSH,
          FLUSH,
        ),
      );
      const first = yield* UploadPack.readFrom(reader, 2, "stream");
      const second = yield* UploadPack.readFrom(reader, 2, "stream");
      const third = yield* UploadPack.readFrom(reader, 2, "stream");
      assert.equal(first._tag, "LsRefs");
      assert.equal(second._tag, "Fetch");
      assert.deepEqual(second._tag === "Fetch" && second.wants, [A]);
      assert.deepEqual(third, { _tag: "End" });
    }),
  );

  it.effect("a stream that closes where a command would start ends the session", () =>
    Effect.gen(function* () {
      const reader = new PktReader(closing());
      assert.deepEqual(yield* UploadPack.readFrom(reader, 2, "stream"), { _tag: "End" });
    }),
  );

  it.effect("refuses v0 negotiation over a stream", () =>
    Effect.gen(function* () {
      const reader = new PktReader(heldOpen(pkt(`want ${A}\n`), FLUSH));
      const error = yield* UploadPack.readFrom(reader, 0, "stream").pipe(Effect.flip);
      assert.equal(error._tag, "Invalid");
    }),
  );

  it.effect("request framing still reads a flush-only body as the auth probe", () =>
    Effect.gen(function* () {
      const reader = new PktReader(closing(FLUSH));
      assert.deepEqual(yield* UploadPack.readFrom(reader, 2, "request"), { _tag: "Probe" });
    }),
  );
});

describe("advertisement lines", () => {
  const bytesOf = (response: Response) =>
    Effect.promise(async () => new Uint8Array(await response.arrayBuffer()));

  it.effect("are the HTTP advertisement without its preamble", () =>
    Effect.gen(function* () {
      const repository = yield* Repository;
      yield* repository.commit({
        branch: "main",
        tree: EMPTY_TREE_OID,
        message: "a",
        author: alice,
      });
      const preamble = concatBytes([pkt("# service=git-upload-pack\n"), FLUSH]);

      const v0 = concatBytes([...(yield* UploadPack.advertiseLines(0))]);
      assert.deepEqual(yield* bytesOf(yield* UploadPack.advertise(0)), concatBytes([preamble, v0]));
      assert.ok(!decoder.decode(v0).includes("# service="));

      // v2 carries no preamble over HTTP either.
      const v2 = concatBytes([...(yield* UploadPack.advertiseLines(2))]);
      assert.deepEqual(yield* bytesOf(yield* UploadPack.advertise(2)), v2);

      const receive = decoder.decode(
        concatBytes([...(yield* Protocol.advertiseLines("git-receive-pack"))]),
      );
      assert.match(receive.slice(4), /^[0-9a-f]{40} refs\/heads\/main\0report-status /);
    }).pipe(Effect.provide(live)),
  );
});

describe("RequestBody.limited", () => {
  it.effect("refuses past the ceiling, counting across chunks", () =>
    Effect.gen(function* () {
      const source = (async function* () {
        yield new Uint8Array(6);
        yield new Uint8Array(6);
      })();
      const outcome = yield* Effect.promise(async () => {
        try {
          for await (const _ of RequestBody.limited(source, 10, "test bytes")) {
            // Drained for its ceiling.
          }
          return null;
        } catch (cause) {
          return Schema.is(RequestLimitExceeded)(cause) ? cause : null;
        }
      });
      assert.equal(outcome?.budget, "test bytes");
      assert.equal(outcome?.limit, 10);
    }),
  );
});

describe("Protocol.receive over a stream", () => {
  /** A pack of `main`'s history, built in a repository of its own. */
  const sourcePack = Effect.gen(function* () {
    const repository = yield* Repository;
    const tip = yield* repository.commit({
      branch: "main",
      tree: EMPTY_TREE_OID,
      message: "pushed",
      author: alice,
    });
    const chunks = yield* Stream.runCollect(repository.packOf([tip], []));
    return { tip, pack: concatBytes([...chunks]) };
  }).pipe(Effect.provide(live));

  const report = (bytes: Uint8Array | null) => (bytes === null ? null : decoder.decode(bytes));

  it.live("lands a push whose client keeps its side open for the report", () =>
    Effect.gen(function* () {
      const { tip, pack } = yield* sourcePack;
      const result = yield* Protocol.receive(
        heldOpen(pkt(`${ZERO} ${tip} refs/heads/topic\0report-status\n`), FLUSH, pack),
        "stream",
      );
      const text = report(result) ?? "";
      assert.ok(text.includes("unpack ok"), text);
      assert.ok(text.includes("ok refs/heads/topic"), text);
      assert.equal(yield* (yield* RefStore).read("refs/heads/topic"), tip);
    }).pipe(Effect.provide(live)),
  );

  it.live("walks a refused push's pack to its trailer before reporting", () =>
    Effect.gen(function* () {
      const { tip, pack } = yield* sourcePack;
      // `HEAD` is refused by name before the pack is read, and the client
      // sent a pack anyway; draining to an end of input would wait forever.
      const result = yield* Protocol.receive(
        heldOpen(pkt(`${ZERO} ${tip} HEAD\0report-status\n`), FLUSH, pack),
        "stream",
      );
      const text = report(result) ?? "";
      assert.ok(text.includes("ng HEAD funny refname"), text);
    }).pipe(Effect.provide(live)),
  );

  it.live("reads no pack for a delete-only push", () =>
    Effect.gen(function* () {
      const repository = yield* Repository;
      const tip: Oid = yield* repository.commit({
        branch: "gone",
        tree: EMPTY_TREE_OID,
        message: "doomed",
        author: alice,
      });
      const result = yield* Protocol.receive(
        heldOpen(pkt(`${tip} ${ZERO} refs/heads/gone\0report-status delete-refs\n`), FLUSH),
        "stream",
      );
      const text = report(result) ?? "";
      assert.ok(text.includes("ok refs/heads/gone"), text);
      assert.equal(yield* (yield* RefStore).read("refs/heads/gone"), null);
    }).pipe(Effect.provide(live)),
  );

  it.live("answers a bare flush with no report", () =>
    Effect.gen(function* () {
      assert.equal(yield* Protocol.receive(heldOpen(FLUSH), "stream"), null);
    }).pipe(Effect.provide(live)),
  );
});
