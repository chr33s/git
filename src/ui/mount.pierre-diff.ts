/**
 * `@pierre/diffs`, mounted.
 *
 * A diff renderer owns its subtree: it builds DOM, holds a Shiki highlighter,
 * and keeps state the view's diffing has no business touching. So the view
 * declares an empty host element and this attaches the library to it — the
 * library owns the subtree, the mount owns the lifetime, and the Model owns
 * the facts (which file, which sides, which palette).
 *
 * Everything is built inside the acquire body, never before it. `acquireRelease`
 * only guarantees "acquire completed, therefore release is registered": a
 * renderer constructed before the call and merely returned from it can leak if
 * acquisition is interrupted, which a fast reader clicking through Change
 * Requests can cause.
 *
 * The import is inside too, and lazily: `@pierre/diffs` brings Shiki, whose
 * default entry carries every bundled grammar and theme. Only two screens ever
 * need it, so it loads on first mount rather than in the entry bundle.
 *
 * The body runs once per element, and a render that changes the args (another
 * file, another palette) arrives on `changes`. Each arrival releases the
 * renderer before the last and builds a new one, which is what a fresh mount
 * on the same element would do.
 */
import { Effect, Schema, Stream } from "effect";
import { Component, Mount } from "effect/ui";

import { diffs } from "./highlight.ts";
import { Theme } from "./app.model.ts";

export const PierreDiff = Mount.make(
  "PierreDiff",
  {
    args: {
      path: Schema.String,
      /** `null` for an added file: there is no side to show it against. */
      oldContents: Schema.NullOr(Schema.String),
      /** `null` for a removed file. One of the two is always present. */
      newContents: Schema.NullOr(Schema.String),
      theme: Theme,
    },
  },
  (host: HTMLElement, _args, changes) =>
    changes.pipe(
      Stream.switchMap(({ path, oldContents, newContents, theme }) =>
        // The callback's scope is this render's: switching to the next one
        // interrupts it, which runs the release below.
        Stream.callback<never>(() =>
          Effect.acquireRelease(
            Effect.gen(function* () {
              const { FileDiff } = yield* Effect.promise(async () => await diffs());
              const renderer = new FileDiff({
                themeType: theme,
                diffStyle: "unified",
                disableFileHeader: true,
                overflow: "scroll",
              });
              const oldFile = oldContents === null ? null : { name: path, contents: oldContents };
              const newFile = newContents === null ? null : { name: path, contents: newContents };
              // A diff entry with neither side would not have been reported as a
              // change, so one of the two is always there — and the renderer's
              // two overloads want the present one named.
              if (newFile === null && oldFile !== null) {
                renderer.render({ oldFile, newFile: null, containerWrapper: host });
              } else if (newFile !== null) {
                renderer.render({ oldFile, newFile, containerWrapper: host });
              }
              return renderer;
            }),
            (renderer) =>
              Effect.sync(() => {
                // `cleanUp` is what releases the resize, interaction and scroll
                // managers and unsubscribes from theme changes — and one of those
                // keeps observed elements in a process-wide map, so skipping it
                // leaks a manager and its detached nodes per file per visit.
                renderer.cleanUp();
                // The library built this subtree; the view never owned it, so
                // emptying the host is the other half of releasing it.
                host.replaceChildren();
              }),
          ),
        ),
      ),
      Stream.runDrain,
      Effect.as(Component.noop),
    ),
);
