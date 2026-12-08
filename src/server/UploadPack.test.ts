/**
 * The published upload-pack server, driven with nothing but the package's own
 * exports — no host, no auth, no hub.
 *
 * Most of this file is the request reader: it is the one part written to by
 * whoever is asking, so what it refuses matters as much as what it accepts.
 */
import assert from "node:assert/strict";
import { describe, it } from "@effect/vitest";
import { Effect, Layer } from "effect";

import { Errors, Format, Memory, Pkt, Repository, type Store, UploadPack } from "../index.ts";

const { DELIM, FLUSH, pkt } = Pkt;

const live = Repository.layer.pipe(
  Layer.provide(Repository.hooksNoop),
  Layer.provide(Memory.stores),
);

const author = { name: "Alice", email: "alice@example.com", at: new Date(1.7e12), offset: 0 };
const A = "a".repeat(40);

/** main: a <- b, plus `secret` on an unrelated root. */
const history = Effect.gen(function* () {
  const repository = yield* Repository.Repository;
  const commitOn = (branch: string, message: string) =>
    repository.commit({ branch, tree: Format.EMPTY_TREE_OID, message, author });
  const a = yield* commitOn("main", "a");
  const b = yield* commitOn("main", "b");
  const hidden = yield* commitOn("secret", "elsewhere");
  return { a, b, hidden };
});

const chunks = (...parts: ReadonlyArray<Uint8Array>) =>
  (async function* () {
    yield Format.concatBytes([...parts]);
  })();

const post = (parts: ReadonlyArray<Uint8Array>, v2 = false) =>
  new Request("http://host/repo/git-upload-pack", {
    method: "POST",
    headers: v2 ? { "git-protocol": "version=2" } : {},
    body: Format.concatBytes([...parts]),
  });

const text = (response: Response) => Effect.promise(() => response.text());

describe("UploadPack.read", () => {
  it.effect("reads a v0 round into plain data", () =>
    Effect.gen(function* () {
      const command = yield* UploadPack.read(
        chunks(
          pkt(`want ${A} multi_ack_detailed side-band-64k agent=git/2\n`),
          pkt(`shallow ${"b".repeat(40)}\n`),
          pkt("deepen 3\n"),
          FLUSH,
          pkt(`have ${"c".repeat(40)}\n`),
          pkt("done\n"),
        ),
        0,
      );
      assert.deepEqual(command, {
        _tag: "Fetch",
        version: 0,
        wants: [A],
        haves: ["c".repeat(40)],
        clientShallow: ["b".repeat(40)],
        notRefs: [],
        depth: 3,
        since: undefined,
        done: true,
        sideband: true,
        multiAck: true,
      });
    }),
  );

  it.effect("reads v2 ls-refs and fetch, ignoring only what stock git sends", () =>
    Effect.gen(function* () {
      assert.deepEqual(
        yield* UploadPack.read(
          chunks(
            pkt("command=ls-refs\n"),
            pkt("agent=git/2\n"),
            pkt("object-format=sha1\n"),
            DELIM,
            pkt("peel\n"),
            pkt("symrefs\n"),
            pkt("ref-prefix refs/heads/\n"),
            FLUSH,
          ),
          2,
        ),
        { _tag: "LsRefs", prefixes: ["refs/heads/"], peel: true, symrefs: true, unborn: false },
      );
      const fetch = yield* UploadPack.read(
        chunks(
          pkt("command=fetch\n"),
          DELIM,
          pkt("thin-pack\n"),
          pkt("no-progress\n"),
          pkt("ofs-delta\n"),
          pkt("include-tag\n"),
          pkt(`want ${A}\n`),
          pkt("deepen-since 1700000000\n"),
          pkt("done\n"),
          FLUSH,
        ),
        2,
      );
      assert.equal(fetch._tag, "Fetch");
      assert.ok(fetch._tag === "Fetch");
      assert.deepEqual(fetch.wants, [A]);
      assert.equal(fetch.since?.getTime(), 1.7e12);
      assert.equal(fetch.done, true);
    }),
  );

  it.effect("recognises the authentication probe in both versions", () =>
    Effect.gen(function* () {
      assert.deepEqual(yield* UploadPack.read(chunks(FLUSH), 0), { _tag: "Probe" });
      assert.deepEqual(yield* UploadPack.read(chunks(FLUSH), 2), { _tag: "Probe" });
    }),
  );

  const refused: ReadonlyArray<readonly [string, 0 | 2, ReadonlyArray<Uint8Array>]> = [
    ["v0 want with a short oid", 0, [pkt("want abc\n"), pkt("done\n")]],
    ["v0 want with trailing bytes", 0, [pkt(`want ${A}\n`), pkt(`want ${A}zz\n`)]],
    ["v0 have that is not hex", 0, [pkt(`want ${A}\n`), pkt(`have ${"g".repeat(40)}\n`)]],
    ["v0 deepen with a suffix", 0, [pkt(`want ${A}\n`), pkt("deepen 1abc\n")]],
    ["v0 negative deepen", 0, [pkt(`want ${A}\n`), pkt("deepen -1\n")]],
    ["v0 deepen-since out of range", 0, [pkt(`want ${A}\n`), pkt("deepen-since 99999999999999\n")]],
    ["v0 deepen-not with a control byte", 0, [pkt(`want ${A}\n`), pkt("deepen-not a\u0000b\n")]],
    ["v0 unadvertised filter", 0, [pkt(`want ${A}\n`), pkt("filter blob:none\n")]],
    ["v0 done with an argument", 0, [pkt(`want ${A}\n`), pkt("done now\n")]],
    ["v0 nothing wanted", 0, [pkt(`have ${A}\n`), pkt("done\n")]],
    ["v2 unknown command", 2, [pkt("command=object-info\n"), DELIM, FLUSH]],
    ["v2 no command", 2, [pkt("agent=x\n"), DELIM, pkt(`want ${A}\n`), FLUSH]],
    ["v2 sha256", 2, [pkt("command=fetch\n"), pkt("object-format=sha256\n"), DELIM, FLUSH]],
    ["v2 want with a bad oid", 2, [pkt("command=fetch\n"), DELIM, pkt("want xyz\n"), FLUSH]],
    [
      "v2 unadvertised want-ref",
      2,
      [pkt("command=fetch\n"), DELIM, pkt(`want ${A}\n`), pkt("want-ref refs/heads/main\n"), FLUSH],
    ],
    [
      "v2 relative deepen",
      2,
      [
        pkt("command=fetch\n"),
        DELIM,
        pkt(`want ${A}\n`),
        pkt("deepen 1\n"),
        pkt("deepen-relative\n"),
      ],
    ],
    ["v2 fetch with nothing wanted", 2, [pkt("command=fetch\n"), DELIM, pkt("done\n"), FLUSH]],
    [
      "v2 unknown ls-refs argument",
      2,
      [pkt("command=ls-refs\n"), DELIM, pkt("everything\n"), FLUSH],
    ],
    ["v2 probe with trailing bytes", 2, [FLUSH, pkt("command=fetch\n")]],
  ];

  it.effect.each(refused)("refuses %s as Invalid", ([, version, parts]) =>
    Effect.gen(function* () {
      const error = yield* UploadPack.read(chunks(...parts), version).pipe(Effect.flip);
      assert.ok(error instanceof Errors.Invalid, JSON.stringify(error));
    }),
  );

  it.effect("reports broken framing as PackCorrupt, never as a defect", () =>
    Effect.gen(function* () {
      const encoder = new TextEncoder();
      for (const bytes of ["00zz", "0003", "0010want", "ffff", "\u0000\u0001\u0002\u0003"]) {
        for (const version of [0, 2] as const) {
          const error = yield* UploadPack.read(chunks(encoder.encode(bytes)), version).pipe(
            Effect.flip,
          );
          assert.ok(error instanceof Errors.PackCorrupt, `${bytes} v${version}`);
        }
      }
    }),
  );

  it.effect("does not repeat a hostile line back whole", () =>
    Effect.gen(function* () {
      const error = yield* UploadPack.read(
        chunks(pkt(`want ${A}\n`), pkt(`bogus\u001b[31m ${"x".repeat(5000)}\n`)),
        0,
      ).pipe(Effect.flip);
      assert.ok(error instanceof Errors.Invalid);
      assert.ok(error.reason.length < 120);
      assert.ok(!error.reason.includes("\u001b"));
    }),
  );

  it.effect("stops at the line budget", () =>
    Effect.gen(function* () {
      const many = Array.from({ length: 10 }, () => pkt(`want ${A}\n`));
      const error = yield* UploadPack.read(chunks(...many), 0, { negotiationLines: 5 }).pipe(
        Effect.flip,
      );
      assert.ok(error instanceof Errors.RequestLimitExceeded);
      assert.equal(error.budget, "negotiation lines");
    }),
  );
});

describe("UploadPack.serve", () => {
  it.effect("applies the byte budget with no host configured", () =>
    Effect.gen(function* () {
      const error = yield* UploadPack.serve(post([pkt(`want ${A}\n`), pkt("done\n")]), {
        limits: { ...UploadPack.defaultLimits, negotiationBytes: 8 },
      }).pipe(Effect.flip);
      assert.ok(error instanceof Errors.RequestLimitExceeded);
      assert.equal(error.budget, "negotiation bytes");
    }).pipe(Effect.provide(live)),
  );

  it.effect("applies the graph budget to the plan", () =>
    Effect.gen(function* () {
      const { b } = yield* history;
      const error = yield* UploadPack.serve(post([pkt(`want ${b}\n`), pkt("done\n")]), {
        limits: { ...UploadPack.defaultLimits, fetchGraphSteps: 1 },
      }).pipe(Effect.flip);
      assert.ok(error instanceof Errors.RequestLimitExceeded);
      assert.equal(error.budget, "fetch graph steps");
    }).pipe(Effect.provide(live)),
  );

  it.effect("answers a v0 clone with NAK and a pack", () =>
    Effect.gen(function* () {
      const { b } = yield* history;
      const response = yield* UploadPack.serve(post([pkt(`want ${b}\n`), FLUSH, pkt("done\n")]));
      assert.equal(response.headers.get("content-type"), "application/x-git-upload-pack-result");
      const bytes = new Uint8Array(yield* Effect.promise(() => response.arrayBuffer()));
      assert.equal(new TextDecoder().decode(bytes.subarray(0, 12)), "0008NAK\nPACK");
    }).pipe(Effect.provide(live)),
  );

  it.effect("hides refs the caller says do not exist, in both advertisements", () =>
    Effect.gen(function* () {
      const { hidden } = yield* history;
      const visible = (name: string) => name !== "refs/heads/secret";

      const v0 = yield* text(yield* UploadPack.advertise(0, { visible }));
      assert.ok(v0.includes("refs/heads/main"));
      assert.ok(!v0.includes("secret") && !v0.includes(hidden));

      const v2 = yield* text(
        yield* UploadPack.serve(post([pkt("command=ls-refs\n"), DELIM, FLUSH], true), { visible }),
      );
      assert.ok(v2.includes("refs/heads/main"));
      assert.ok(!v2.includes("secret") && !v2.includes(hidden));
    }).pipe(Effect.provide(live)),
  );

  it.effect.each([0, 2] as const)("under wants: tips, serves only visible ref values, v%s", (v) =>
    Effect.gen(function* () {
      const { a, b, hidden } = yield* history;
      const options: UploadPack.Options = {
        wants: "tips",
        visible: (name) => name !== "refs/heads/secret",
      };
      const want = (oid: string) =>
        v === 2
          ? post([pkt("command=fetch\n"), DELIM, pkt(`want ${oid}\n`), pkt("done\n"), FLUSH], true)
          : post([pkt(`want ${oid}\n`), FLUSH, pkt("done\n")]);

      const served = yield* UploadPack.serve(want(b), options);
      assert.equal(served.status, 200);
      yield* Effect.promise(() => served.arrayBuffer());

      // A hidden ref's tip, and an ancestor that no ref names: both are in
      // the store, and neither is this caller's to ask for.
      for (const oid of [hidden, a]) {
        const error = yield* UploadPack.serve(want(oid), options).pipe(Effect.flip);
        assert.ok(error instanceof Errors.Invalid);
        assert.equal(error.reason, `not our ref ${oid}`);
      }
      // The default keeps serving any oid, which is what hub refs rely on.
      const any = yield* UploadPack.serve(want(a));
      yield* Effect.promise(() => any.arrayBuffer());
    }).pipe(Effect.provide(live)),
  );

  it.effect("asks for absences only when a walk hits one", () =>
    Effect.gen(function* () {
      const { b } = yield* history;
      let asked = 0;
      const absent = Effect.sync((): ReadonlySet<Store.Oid> => {
        asked++;
        return new Set();
      });
      const response = yield* UploadPack.serve(post([pkt(`want ${b}\n`), pkt("done\n")]), {
        absent,
      });
      yield* Effect.promise(() => response.arrayBuffer());
      assert.equal(asked, 0);
    }).pipe(Effect.provide(live)),
  );

  it.effect("routes only upload-pack", () =>
    Effect.gen(function* () {
      yield* history;
      const get = (url: string) => UploadPack.handle(new Request(url));
      const advert = yield* get(
        "http://host/any/prefix/repo.git/info/refs?service=git-upload-pack",
      );
      assert.equal(
        advert?.headers.get("content-type"),
        "application/x-git-upload-pack-advertisement",
      );
      assert.equal(yield* get("http://host/repo/info/refs?service=git-receive-pack"), null);
      assert.equal(yield* get("http://host/repo/info/refs"), null);
      assert.equal(
        yield* UploadPack.handle(
          new Request("http://host/repo/git-receive-pack", { method: "POST", body: "0000" }),
        ),
        null,
      );
    }).pipe(Effect.provide(live)),
  );
});
