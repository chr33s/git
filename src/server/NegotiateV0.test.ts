/**
 * `UploadPack.negotiateV0`: stateful v0 negotiation, scripted. Real git always
 * takes `multi_ack_detailed` when it is offered, so the single-ACK dialect and
 * the exact shape of each round are held here; `Ssh.interop.test.ts` holds the
 * conversation against git itself.
 */
import assert from "node:assert/strict";
import { describe, it } from "@effect/vitest";
import { Effect, Layer } from "effect";

import { Format, Memory, Pkt, Repository, UploadPack } from "../index.ts";

const { FLUSH, PktReader, pkt } = Pkt;
const decoder = new TextDecoder();

const live = Repository.layer.pipe(
  Layer.provide(Repository.hooksNoop),
  Layer.provide(Memory.stores),
);

const author = { name: "Alice", email: "alice@example.com", at: new Date(1.7e12), offset: 0 };
const UNKNOWN = "e".repeat(40);

/** main: a <- b. */
const history = Effect.gen(function* () {
  const repository = yield* Repository.Repository;
  const commit = (message: string) =>
    repository.commit({ branch: "main", tree: Format.EMPTY_TREE_OID, message, author });
  return { a: yield* commit("a"), b: yield* commit("b") };
});

/** Run a whole client script; return the text lines before the pack, and whether one came. */
const converse = (script: ReadonlyArray<Uint8Array>) =>
  Effect.gen(function* () {
    const sent: Uint8Array[] = [];
    yield* UploadPack.negotiateV0(
      new PktReader(
        (async function* () {
          yield Format.concatBytes([...script]);
        })(),
      ),
      (bytes) => Effect.sync(() => void sent.push(bytes)),
    );
    const output = Format.concatBytes(sent);
    const lines: string[] = [];
    let at = 0;
    while (at + 4 <= output.length) {
      const header = decoder.decode(output.subarray(at, at + 4));
      if (header === "PACK") return { lines, pack: "raw" as const };
      const length = Number.parseInt(header, 16);
      if (length === 0) {
        lines.push("0000");
        at += 4;
        continue;
      }
      const payload = output.subarray(at + 4, at + length);
      if (payload[0] === 1) return { lines, pack: "band" as const };
      lines.push(decoder.decode(payload).replace(/\n$/, ""));
      at += length;
    }
    return { lines, pack: null };
  });

describe("UploadPack.negotiateV0", () => {
  it.effect("single-ACK: NAK while nothing is common, one ACK at the first, then the pack", () =>
    Effect.gen(function* () {
      const { a, b } = yield* history;
      const result = yield* converse([
        pkt(`want ${b}\n`),
        FLUSH,
        pkt(`have ${UNKNOWN}\n`),
        FLUSH,
        pkt(`have ${a}\n`),
        FLUSH,
        pkt(`have ${a}\n`),
        FLUSH,
        pkt("done\n"),
      ]);
      // The second offer of `a` is remembered, not acknowledged again, and
      // `done` adds nothing once the ACK has gone out.
      assert.deepEqual(result, { lines: ["NAK", `ACK ${a}`], pack: "raw" });
    }).pipe(Effect.provide(live)),
  );

  it.effect("multi_ack_detailed: common, then ready once a pack can be cut, NAK per round", () =>
    Effect.gen(function* () {
      const { a, b } = yield* history;
      const result = yield* converse([
        pkt(`want ${b} multi_ack_detailed side-band-64k\n`),
        FLUSH,
        pkt(`have ${UNKNOWN}\n`),
        FLUSH,
        pkt(`have ${a}\n`),
        FLUSH,
        pkt("done\n"),
      ]);
      assert.deepEqual(result, {
        lines: ["NAK", `ACK ${a} common`, `ACK ${a} ready`, "NAK", `ACK ${a}`],
        pack: "band",
      });
    }).pipe(Effect.provide(live)),
  );

  it.effect("a clone: nothing offered, NAK, then the pack", () =>
    Effect.gen(function* () {
      const { b } = yield* history;
      const result = yield* converse([pkt(`want ${b} multi_ack_detailed\n`), FLUSH, pkt("done\n")]);
      assert.deepEqual(result, { lines: ["NAK"], pack: "raw" });
    }).pipe(Effect.provide(live)),
  );

  it.effect("deepening: the boundary straight after the want list", () =>
    Effect.gen(function* () {
      const { b } = yield* history;
      const result = yield* converse([pkt(`want ${b}\n`), pkt("deepen 1\n"), FLUSH, pkt("done\n")]);
      assert.deepEqual(result, { lines: [`shallow ${b}`, "0000", "NAK"], pack: "raw" });
    }).pipe(Effect.provide(live)),
  );

  it.effect("ends quietly on a bare flush, and refuses a have before the want list ends", () =>
    Effect.gen(function* () {
      const { a, b } = yield* history;
      assert.deepEqual(yield* converse([FLUSH]), { lines: [], pack: null });
      const error = yield* converse([pkt(`want ${b}\n`), pkt(`have ${a}\n`), FLUSH]).pipe(
        Effect.flip,
      );
      assert.equal(error._tag, "Invalid");
    }).pipe(Effect.provide(live)),
  );
});
