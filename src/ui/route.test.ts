/**
 * The address bar is the one piece of state a user can type, bookmark and
 * send to someone else, so what these pin is the round trip: a path the
 * application writes is a path it reads back the same way, including the file
 * paths and Unicode ids that made the old fragment routes brittle.
 *
 * Against `app.route.ts` — the router the application runs — rather than a
 * copy of it kept for testing, so a regression in the real parser fails here.
 */
import assert from "node:assert/strict";
import { describe, it } from "@effect/vitest";

import { Effect, Option } from "effect";

import { UI_HOME, UI_PREFIX } from "../server/Route.ts";
import { AppRoute, bareCode } from "./app.route.ts";
import { fromLegacyHash, PREFIX } from "./route.ts";

// The browser Router sets the same base when its Layer is built, so the tests
// read and print the addresses the page does: under `/hub`.
AppRoute.setBase(PREFIX);

const at = (pathname: string): AppRoute => Option.getOrThrow(AppRoute.parse(pathname));
const urlOf = (route: AppRoute): string => AppRoute.print(route);
const code = (path: string): AppRoute => AppRoute.Code({ params: { "*": path } });
const detail = (id: string): AppRoute => AppRoute.Detail({ params: { id } });
const notFound = (path: string): AppRoute => AppRoute.NotFound({ params: { "*": path } });

describe("the prefix", () => {
  it.effect("is the one the hosts reserve and match on", () =>
    Effect.sync(() => {
      // Two literals, one boundary: `src/server/Route.ts` refuses `hub` as a
      // repository name and both hosts answer under it, while this module is
      // what the page's own addresses are built from. They cannot be allowed
      // to drift apart in silence.
      assert.equal(PREFIX, UI_PREFIX);
    }),
  );

  it.effect("sends the hosts' home to the screen the shell opens by default", () =>
    Effect.sync(() => {
      assert.deepEqual(at(UI_HOME), bareCode());
      assert.equal(urlOf(bareCode()), UI_HOME);
    }),
  );
});

describe("routeOfUrl", () => {
  it.effect("reads the screen and what it opens", () =>
    Effect.sync(() => {
      assert.deepEqual(at("/hub/tasks"), AppRoute.Tasks());
      assert.deepEqual(at("/hub/detail/CR-14"), detail("CR-14"));
    }),
  );

  it.effect("keeps a file path whole", () =>
    Effect.sync(() => {
      // The slashes are route structure, so the path is everything after the
      // screen — not just the segment that follows it.
      assert.deepEqual(at("/hub/code/src/server/Api.ts"), code("src/server/Api.ts"));
    }),
  );

  it.effect("opens the default screen for the prefix alone and the entry file", () =>
    Effect.sync(() => {
      assert.deepEqual(at("/hub"), bareCode());
      assert.deepEqual(at("/hub/index.html"), bareCode());
    }),
  );

  it.effect("says an address it does not have is not found", () =>
    Effect.sync(() => {
      assert.deepEqual(at("/hub/nope"), notFound("nope"));
      // Whole segments: `hubbub` is a repository, not this prefix.
      assert.equal(Option.isNone(AppRoute.parse("/hubbub/tasks")), true);
    }),
  );

  it.effect("reports a malformed escape rather than throwing on it", () =>
    Effect.sync(() => {
      // `decodeURIComponent` throws on a truncated escape; the shell shows a
      // visible error instead of failing during initialisation.
      assert.deepEqual(at("/hub/code/%E0%A4%A"), notFound("code/%E0%A4%A"));
      assert.deepEqual(at("/hub/detail/%E0%A4%A"), notFound("detail/%E0%A4%A"));
    }),
  );
});

describe("urlOf", () => {
  it.effect("round-trips every id through the address bar", () =>
    Effect.sync(() => {
      for (const route of [
        code("src/a b/#hash%.ts"),
        code("docs/ünïcode.md"),
        detail("CR-14"),
        // One segment in the route, so a slash inside an id is escaped rather
        // than read back as structure.
        detail("a/b"),
        detail("ünï code#1"),
        AppRoute.Activity(),
        AppRoute.Tasks(),
        AppRoute.Settings(),
        AppRoute.Search(),
      ]) {
        assert.deepEqual(at(urlOf(route)), route);
      }
    }),
  );

  it.effect("encodes per segment, so structure survives and content escapes", () =>
    Effect.sync(() => {
      assert.equal(urlOf(code("a/b c")), "/hub/code/a/b%20c");
      assert.equal(urlOf(detail("a/b")), "/hub/detail/a%2Fb");
    }),
  );
});

describe("fromLegacyHash", () => {
  it.effect("rewrites the addresses this UI used before /hub", () =>
    Effect.sync(() => {
      assert.equal(fromLegacyHash("#/tasks"), "/hub/tasks");
      assert.equal(fromLegacyHash("#/detail/CR-14"), "/hub/detail/CR-14");
      // Already encoded by whoever wrote the link; passed through untouched
      // so it decodes to the same id the old shell would have read.
      assert.equal(fromLegacyHash("#/code/src/a%20b.ts"), "/hub/code/src/a%20b.ts");
    }),
  );

  it.effect("leaves a fragment that is not a route alone", () =>
    Effect.sync(() => {
      assert.equal(fromLegacyHash(""), null);
      assert.equal(fromLegacyHash("#section"), null);
      assert.equal(fromLegacyHash("#/nope"), null);
    }),
  );
});
