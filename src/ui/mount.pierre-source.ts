/**
 * `@pierre/diffs`'s file renderer, mounted — read-only, and editable.
 *
 * The same highlighted surface serves both: the pencil attaches the package's
 * edit mode to the already-rendered file, which is what gives the editor its
 * own undo stack over exactly the text on screen.
 *
 * The draft does not live in here. The editor reports every change back as a
 * Message and the Model holds the text, so what a commit writes is what the
 * Model says — which is the spec's rule for this integration, and the
 * difference between one source of truth and two.
 *
 * A stream mount, because an editing session emits as long as it is open. A
 * read-only view emits once and then nothing, which costs nothing.
 */
import { Effect, Queue, Schema, Stream } from "effect";
import { Mount } from "effect/ui";

import { diffs } from "./highlight.ts";
import { Theme } from "./app.model.ts";
import { AppMessage } from "./app.message.ts";

export const PierreSource = Mount.makeStream(
  "PierreSource",
  {
    args: {
      /** The file's name, which is what picks its grammar. */
      name: Schema.String,
      /** The text to show. In edit mode this seeds the session, once. */
      contents: Schema.String,
      editable: Schema.Boolean,
      theme: Theme,
    },
  },
  (host: HTMLElement, { name, contents, editable, theme }) =>
    // Built once from the first args. The view keys the host element on what
    // should rebuild it (file, palette, edit mode, session), so a new file
    // is a new mount; later renders must not rebuild a live editor, which
    // would steal the caret from the path field while a new file is named.
    Stream.callback<AppMessage>((queue) =>
      Effect.acquireRelease(
        Effect.gen(function* () {
          const { File, Editor } = yield* Effect.promise(async () => await diffs());

          // A fresh `File` appends its own `<diffs-container>` and never
          // removes a predecessor's, so the host is emptied first: without
          // this, every discarded viewer left its pane stacked above the live
          // one on a client swap or a branch switch.
          host.replaceChildren();
          const viewer = new File({
            themeType: theme,
            disableFileHeader: true,
            overflow: "scroll",
            stickyHeader: false,
          });
          viewer.render({ file: { name, contents }, containerWrapper: host });

          if (!editable) return { viewer, session: null, detach: null };

          const session = new Editor("file", {
            // This is the whole contract with the Model: every keystroke the
            // package resolves into a document change comes back as a
            // Message, and the Model's `draft` is what a commit writes.
            onChange: () => {
              Queue.offerUnsafe(queue, AppMessage.ChangedFileDraft({ text: session.getText() }));
            },
          });
          const detach = session.edit(viewer);
          // With a line, not bare: a bare `focus()` moves element focus
          // without placing a caret, and a contenteditable with no selection
          // swallows keystrokes. The surface materialises through the
          // package's own render queue some frames after attach, so this is
          // asked for on the next frame rather than immediately.
          requestAnimationFrame(() => {
            session.focus({ lineNumber: "first-visible" });
          });
          return { viewer, session, detach };
        }),
        ({ viewer, session, detach }) =>
          Effect.sync(() => {
            // Detaching first: the draft dies with the session, and the
            // viewer owns the pane again. Both are the library's, and the
            // host element is the view's to remove.
            detach?.();
            session?.cleanUp();
            // Then the viewer itself. `cleanUp` is what releases the resize
            // and interaction managers and unsubscribes from theme changes,
            // and the resize manager holds its observed elements in a
            // process-wide map — so a viewer left uncleaned pins the file's
            // whole rendered subtree for the life of the page, once per file
            // opened.
            viewer.cleanUp();
          }),
      ),
    ),
);
