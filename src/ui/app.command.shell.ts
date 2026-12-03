/**
 * The shell's one-shot effects: the palette, the rail, and focus.
 *
 * Small, but they are the reason `update` can stay pure. Each writes to
 * something outside the Model — `localStorage`, the document element, the
 * focus ring — and answers with a Message, so the write is visible in the
 * same history as the click that caused it.
 */
import { Effect, Layer, Schema } from "effect";
import { Command } from "effect/ui";

import { Theme } from "./app.model.ts";
import { AppMessage } from "./app.message.ts";
import * as palette from "./theme.ts";

/**
 * Pin a palette: stamps the root so `tokens.css` switches, and remembers it.
 *
 * `index.html` reads the same key synchronously before first paint, which is
 * what keeps a dark-mode reader from seeing a white flash. This Command and
 * that script are the two halves of one contract, and `theme.ts` holds both.
 */
export class ApplyTheme extends Command.Service<ApplyTheme>()("ui/ApplyTheme", {
  args: { theme: Theme },
  success: AppMessage,
}) {
  static readonly layer = this.toLayer(
    Effect.succeed(({ theme }) =>
      Effect.sync(() => {
        palette.apply(theme);
        return AppMessage.ChangedTheme({ theme });
      }),
    ),
  );
}

/** Where the rail remembers being collapsed — `theme.ts`'s pattern. */
export const RAIL_KEY = "gp-nav-collapsed";

/** Remember the rail's width, the way `theme.ts` remembers the palette. */
export class RememberRail extends Command.Service<RememberRail>()("ui/RememberRail", {
  args: { collapsed: Schema.Boolean },
}) {
  static readonly layer = this.toLayer(
    Effect.succeed(({ collapsed }) =>
      Effect.sync(() => {
        try {
          localStorage.setItem(RAIL_KEY, String(collapsed));
        } catch {
          // A browser refusing storage is a browser that forgets the rail's
          // width between sessions. It is not a reason to fail the click.
        }
      }),
    ),
  );
}

/** What the page last remembered, for the first Model. */
export const railCollapsed = (): boolean => {
  try {
    return localStorage.getItem(RAIL_KEY) === "true";
  } catch {
    return false;
  }
};

/**
 * Move focus to the element a selector finds.
 *
 * A missing element is recovered rather than propagated: the input is behind a
 * render, and asking for it in the same turn that expanded the rail is a race
 * the reader can win. Nothing is broken when it loses.
 */
export class FocusSearch extends Command.Service<FocusSearch>()("ui/FocusSearch", {
  args: { selector: Schema.String },
}) {
  static readonly layer = this.toLayer(
    Effect.succeed(({ selector }) =>
      Effect.sync(() => {
        document.querySelector<HTMLElement>(selector)?.focus();
      }),
    ),
  );
}

/**
 * Put text on the clipboard.
 *
 * A refusal answers with its own Message rather than the success's: the
 * button's "Copied" is a claim about the clipboard, and a reader who trusts it
 * after a denied write pastes whatever was there before — the wrong URL into
 * a terminal. The refusal itself is not announced; the browser has said so.
 */
export class CopyText extends Command.Service<CopyText>()("ui/CopyText", {
  args: { text: Schema.String },
  success: AppMessage,
}) {
  static readonly layer = this.toLayer(
    Effect.succeed(({ text }) =>
      Effect.tryPromise(async () => await navigator.clipboard.writeText(text)).pipe(
        Effect.as(AppMessage.CompletedCopy()),
        Effect.orElseSucceed(() => AppMessage.FailedCopy()),
      ),
    ),
  );
}

/**
 * How long "Copied" stays on the button.
 *
 * A Command because `update` is pure and a wait is not a fact. The write
 * settles in a millisecond or two, so without this the confirmation was
 * replaced before anyone could read it.
 */
export class ForgetCopied extends Command.Service<ForgetCopied>()("ui/ForgetCopied", {
  success: AppMessage,
}) {
  static readonly layer = this.toLayer(
    Effect.succeed(() => Effect.sleep("1500 millis").pipe(Effect.as(AppMessage.ForgotCopied()))),
  );
}

/** Keep typing responsive while delaying the repository search. */
export class DebounceSearch extends Command.Service<DebounceSearch>()("ui/DebounceSearch", {
  args: { query: Schema.String, version: Schema.Finite },
  success: AppMessage,
}) {
  static readonly layer = this.toLayer(
    Effect.succeed(({ query, version }) =>
      Effect.sleep("200 millis").pipe(
        Effect.as(AppMessage.CompletedSearchDebounce({ query, version })),
      ),
    ),
  );
}

/** The shell's Commands, for the root to provide. */
export const layer = Layer.mergeAll(
  ApplyTheme.layer,
  RememberRail.layer,
  FocusSearch.layer,
  CopyText.layer,
  ForgetCopied.layer,
  DebounceSearch.layer,
);
