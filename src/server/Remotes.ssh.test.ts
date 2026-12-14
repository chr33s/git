import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { describe, it } from "@effect/vitest";
import { Effect } from "effect";

import { generate } from "../crypto/SshSignature.ts";
import type { Sql } from "../git/Sql.ts";
import { opensshPrivateKey } from "../testing/Hub.ts";
import { Remotes, sql, validate } from "./Remotes.ts";

const PIN = `SHA256:${"A".repeat(43)}`;
const key = Effect.map(generate("remote"), (generated) => opensshPrivateKey(generated, "remote"));

const refused = (input: Parameters<typeof validate>[0]) =>
  validate(input).pipe(
    Effect.flip,
    Effect.map((error) => error.field),
  );

describe("ssh:// remotes", () => {
  it.effect("needs a key and pinned SHA256 host keys", () =>
    Effect.gen(function* () {
      const url = "ssh://git@example.com/repo.git";
      assert.equal(yield* refused({ name: "up", url, hostKeys: [PIN] }), "key");
      assert.equal(yield* refused({ name: "up", url, key: yield* key }), "host_keys");
      assert.equal(
        yield* refused({ name: "up", url, key: yield* key, hostKeys: ["not-a-fingerprint"] }),
        "host_keys",
      );
      const ok = yield* validate({ name: "up", url, key: yield* key, hostKeys: [PIN] });
      assert.deepEqual(ok.hostKeys, [PIN]);
    }),
  );

  it.effect("refuses a password in the URL, and host keys on an https remote", () =>
    Effect.gen(function* () {
      assert.equal(
        yield* refused({
          name: "up",
          url: "ssh://git:secret@example.com/repo",
          key: yield* key,
          hostKeys: [PIN],
        }),
        "url",
      );
      assert.equal(
        yield* refused({ name: "up", url: "https://example.com/repo", hostKeys: [PIN] }),
        "host_keys",
      );
    }),
  );

  it.effect("keeps host keys through the SQL registry", () =>
    Effect.gen(function* () {
      const database = new DatabaseSync(":memory:");
      const db: Sql = {
        exec: (query, ...bindings) => {
          const statement = database.prepare(query);
          const rows = /^\s*select/i.test(query)
            ? statement.all(...bindings)
            : (statement.run(...bindings), []);
          // SAFETY: the registry's own rows, read back with the columns it wrote.
          return { toArray: () => rows as never };
        },
      };
      const registry = yield* Effect.provide(Remotes, sql(db, "repo"));
      yield* registry.add({
        name: "up",
        url: "ssh://git@example.com/repo",
        key: yield* key,
        hostKeys: [PIN],
      });
      assert.deepEqual((yield* registry.get("up"))?.hostKeys, [PIN]);
    }),
  );
});
