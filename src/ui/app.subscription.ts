/**
 * The external event sources the application listens to for as long as it runs.
 *
 * Two, and both are the page's rather than a screen's: the ⌘K the rail
 * advertises, and the operating system's palette preference. Browser history
 * is deliberately absent — the Router subscription owns `popstate` and link
 * interception, so a second listener here would race it.
 */
import { HtmlSubscription } from "effect/ui/html";

import { AppMessage } from "./app.message.ts";
import type { Model } from "./app.model.ts";

/**
 * The page's Subscriptions for a Model.
 *
 * The ⌘K the search row advertises is Ctrl+K too, for keyboards without a ⌘.
 * Rows prevent the default (the table's own default) so the browser's
 * find-in-page never opens, and fire while typing and inside a modal because
 * the shortcut is the page's.
 *
 * The operating system's palette is followed only while the reader has not
 * pinned one: once a palette is stored the page has been told what to show and
 * the system changing its mind is not an instruction. Gating on the Model
 * closes the listener on pinning and reopens it on unpinning.
 */
export const subscriptions = (model: Model) => [
  HtmlSubscription.shortcuts([
    {
      key: "k",
      meta: true,
      message: AppMessage.PressedSearchShortcut(),
      whileTyping: true,
      whileModal: true,
    },
    {
      key: "k",
      ctrl: true,
      message: AppMessage.PressedSearchShortcut(),
      whileTyping: true,
      whileModal: true,
    },
  ]),
  ...(model.themePinned
    ? []
    : [
        HtmlSubscription.onMediaQuery("(prefers-color-scheme: dark)", (dark) =>
          AppMessage.ChangedTheme({ theme: dark ? "dark" : "light" }),
        ),
      ]),
];
