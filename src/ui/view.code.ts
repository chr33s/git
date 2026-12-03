/**
 * Code — the repository explorer and file view.
 *
 * `GET /files` answers every blob at a ref as a flat list of tree paths, and
 * `@pierre/trees` is path-first, so the response feeds it unchanged. Selecting
 * a row fetches that blob and renders it with `@pierre/diffs`, which brings
 * Shiki highlighting and a header matching the design's file card. Both
 * libraries own their subtrees, so both arrive through Mounts.
 *
 * The pane edits as well as views. The pencil attaches the package's edit mode
 * to the rendered file — the same highlighted surface, made writable — and the
 * explorer's "+" opens the same editor over a new path. Committing either pins
 * `expected` to the tip the editor opened at, so a commit that lands mid-edit
 * is a visible conflict rather than a silent overwrite.
 *
 * When the repository cannot be read the screen falls back to the design's own
 * sample tree and README and says so, which keeps the branch reviewable
 * without a running worker — and read-only, since there is nothing to write to.
 */
import type { View } from "effect/ui";
import type { Html } from "effect/ui/html";
import { Menu } from "effect/ui/kit";

import * as AsyncData from "./async-data.ts";
import * as icon from "./icon.ts";
import { AppMessage } from "./app.message.ts";
import type { CodeView, HeadCommit, Model } from "./app.model.ts";
import * as Code from "./code.ts";
import { viewOf } from "./code.ts";
import type { MenuName } from "./controls.ts";
import { PierreDiff } from "./mount.pierre-diff.ts";
import { PierreSource } from "./mount.pierre-source.ts";
import { PierreTree } from "./mount.pierre-tree.ts";
import { modal } from "./view.controls.ts";

type H = Html.H<AppMessage>;

/** A detached HEAD can be read or branched from, but commits need a branch. */
const writable = (view: CodeView): boolean =>
  !view.offline && Code.writableBranch(view.ref, view.branches, view.defaultBranch);

/**
 * The events every menu here shares: whether it is open is `model.controls`,
 * so a request to open or close and a pick are messages for `update`.
 */
const menuEvents = (name: MenuName) => ({
  RequestedOpen: () => AppMessage.RequestedOpenMenu({ name }),
  RequestedClose: () => AppMessage.RequestedCloseMenu({ name }),
  Picked: ({ value }: { readonly value: string }) => AppMessage.PickedMenuItem({ name, value }),
  Highlighted: () => undefined,
  RequestedQuery: () => undefined,
  Settled: () => undefined,
});

const explorer = (h: H, model: Model, view: CodeView) =>
  h.div.class("gp-explorer").children(
    h.div.class("gp-explorer-head").children(
      h.div.class("gp-explorer-title").children("Explorer"),
      h.div.class("gp-explorer-actions").children(
        h.button
          .class("gp-icon-btn")
          .attr("type", "button")
          .attr(
            "title",
            Code.unreachable(view)
              ? "Read-only — the git+ API is not reachable"
              : view.pending
                ? "Reading the repository…"
                : !writable(view)
                  ? "Select or create a branch to edit"
                  : "New file",
          )
          .attr("aria-label", "New file")
          .disabled(!writable(view))
          .on("click", AppMessage.ClickedNewFile())
          .children(icon.plus(h)),
        Menu(h, {
          key: "explorer-menu",
          props: {
            open: model.controls.menus.explorer,
            items: [{ value: "refresh", label: "Refresh" }],
          },
          onEmit: menuEvents("explorer"),
          view: (menu) =>
            h.div.class("gp-explorer-menu").children(
              menu
                .trigger({
                  element: h.button
                    .class("gp-icon-btn")
                    .attr("type", "button")
                    .attr("aria-label", "Explorer actions"),
                })
                .children(h.span.attr("title", "Explorer actions").children(icon.ellipsis(h))),
              menu
                .positioner(h.div)
                .children(
                  menu
                    .popup(h.div.class("gp-menu-popup"))
                    .children(
                      menu
                        .item({ element: h.div.class("gp-menu-item"), value: "refresh" })
                        .children(h.span.children("Refresh")),
                    ),
                ),
            ),
        }),
      ),
    ),
    // Keyed on the ref, the paths themselves and which repository this is: a
    // different tree is a different element, so the library builds a fresh
    // one rather than being asked to reconcile two repositories inside one
    // instance. `offline` is part of that — the sample and the real
    // repository can share a ref and a file list, and they do not share a
    // git status. `selected` deliberately is not: the tree owns its scroll
    // and its open folders, and rebuilding it on every click would throw
    // both away.
    //
    // The paths and not how many there are, because a rename leaves the
    // count alone and a host that is not re-keyed is never re-mounted — so
    // the explorer went on listing a file that no longer exists, whose row
    // `ClickedFile` then refuses because the path is not in the tree it is
    // checked against, while the file that replaced it had no row at all.
    h.div
      .key(`${view.ref}:${Code.fingerprint(view.paths.join("\n"))}:${String(view.offline)}`)
      .class("gp-explorer-tree")
      .onMount(
        PierreTree({
          paths: view.paths,
          repo: view.offline ? "" : model.repo,
          selected: view.selected,
          offline: view.offline,
        }),
      ),
  );

const NEW_BRANCH = "__new-branch";
const REBASE = "__rebase";

const branchMenu = (h: H, model: Model, view: CodeView) => {
  const trigger = [icon.branch(h), ` ${view.ref} `, icon.chevronDown(h)];
  if (view.offline) {
    return h.button
      .class("gp-branch-trigger")
      .attr("type", "button")
      .disabled(true)
      .children(trigger);
  }
  const rebase = view.defaultBranch !== null && view.ref !== view.defaultBranch;
  const labelOf = (item: string): string =>
    item === NEW_BRANCH
      ? "New branch"
      : item === REBASE
        ? `Rebase onto ${view.defaultBranch}`
        : item;
  const items = [...view.branches, NEW_BRANCH, ...(rebase ? [REBASE] : [])];
  return h.div.children(
    Menu(h, {
      key: "branch-menu",
      props: {
        open: model.controls.menus.branch,
        items: items.map((value) => ({ value, label: labelOf(value) })),
      },
      onEmit: menuEvents("branch"),
      view: (menu) =>
        h.div.class("gp-branch-menu").children(
          menu
            .trigger({
              element: h.button
                .class("gp-branch-trigger")
                .attr("type", "button")
                .attr("aria-label", `Branch: ${view.ref}`),
            })
            .children(h.span.children(trigger)),
          menu.positioner(h.div).children(
            menu.popup(h.div.class("gp-menu-popup")).children(
              items.map((item) =>
                menu
                  .item({
                    element: h.div.class(
                      "gp-menu-item",
                      item === view.ref && "gp-current",
                      item.startsWith("__") && "gp-menu-action",
                    ),
                    value: item,
                  })
                  .children(
                    h.span.children(
                      item === NEW_BRANCH
                        ? [icon.plus(h, 12), " New branch…"]
                        : item === REBASE
                          ? [icon.branch(h, 12), ` Rebase onto ${view.defaultBranch}`]
                          : [icon.branch(h, 12), ` ${item}`],
                    ),
                  ),
              ),
            ),
          ),
        ),
    }),
    modal(
      h,
      model,
      "newBranch",
      "gp-new-branch",
      () => undefined,
      (dialog) => [
        dialog.title(h.h2.class("gp-dialog-title")).children("New branch"),
        dialog
          .description(h.p.class("gp-dialog-hint"))
          .children(`Created at the tip of ${view.ref} and switched to.`),
        h.form.on("submit", AppMessage.SubmittedNewBranch()).children(
          h.label.class("gp-field-label").attr("for", "gp-new-branch-name").children("Name"),
          h.input
            .id("gp-new-branch-name")
            .class("gp-input")
            .attr("name", "branch")
            .attr("required", "")
            .attr("autocomplete", "off")
            .attr("spellcheck", "false")
            .attr("placeholder", "topic/branch-name")
            .value(model.codeScreen.newBranch)
            .on("input", ({ value }) => AppMessage.ChangedNewBranch({ name: value })),
          model.codeScreen.syncNotice === null
            ? undefined
            : h.p.class("gp-notice").attr("role", "alert").children(model.codeScreen.syncNotice),
          h.div
            .class("gp-dialog-actions")
            .children(
              h.button
                .class("gp-btn-quiet")
                .attr("type", "button")
                .on("click", AppMessage.ClickedCancelNewBranch())
                .children("Cancel"),
              h.button.class("gp-btn-primary").attr("type", "submit").children("Create branch"),
            ),
        ),
      ],
    ),
  );
};

/** The Clone dialog: the smart-HTTP URL, and a copy that says it copied. */
const clone = (h: H, model: Model, url: string) =>
  modal(
    h,
    model,
    "clone",
    "gp-clone",
    (dialog) =>
      dialog
        .trigger(
          h.button
            .class("gp-btn-primary")
            .attr("data-dialog-trigger", "clone")
            .attr("type", "button"),
        )
        .children("Clone"),
    (dialog) => [
      dialog.title(h.h2.class("gp-dialog-title")).children("Clone"),
      dialog
        .description(h.p.class("gp-dialog-hint"))
        .children("Smart HTTP, served from the same place as this page."),
      h.div.class("gp-clone-row").children(
        h.input
          .class("gp-input gp-clone-url")
          .attr("readonly", "")
          .value(url)
          .attr("aria-label", "Clone URL"),
        h.button
          .class("gp-btn-quiet")
          .attr("type", "button")
          .on("click", AppMessage.ClickedClone({ text: url }))
          .children(model.codeScreen.copied ? "Copied" : "Copy"),
      ),
      h.p.class("gp-dialog-hint").children(`git clone ${url}`),
    ],
  );

/**
 * Where this branch stands against origin.
 *
 * Only the local client answers it — against the HTTP client there is no
 * "against" — so the controls are absent rather than showing zeroes.
 */
const syncControls = (h: H, model: Model, view: CodeView) => {
  const sync = model.codeScreen.sync;
  if (sync === null || !writable(view)) return undefined;
  const busy = model.codeScreen.syncing;
  return h.span
    .class("gp-sync")
    .attr("title", "This branch lives in this browser (OPFS); origin is the server.")
    .children(
      h.button
        .class("gp-btn-quiet")
        .attr("type", "button")
        .attr(
          "title",
          sync.ahead === 0
            ? "Nothing to push"
            : `Push ${String(sync.ahead)} commit${sync.ahead === 1 ? "" : "s"} to origin`,
        )
        .disabled(busy || sync.ahead === 0)
        .on("click", AppMessage.ClickedPush())
        .children(`Push ↑${String(sync.ahead)}`),
      h.button
        .class("gp-btn-quiet")
        .attr("type", "button")
        .attr("title", "Fetch origin")
        .disabled(busy)
        .on("click", AppMessage.ClickedFetch())
        .children(`Fetch${sync.behind > 0 ? ` ↓${String(sync.behind)}` : ""}`),
      // Only off the default branch: a Change Request proposing a branch onto
      // itself is not a proposal.
      view.defaultBranch === null || view.ref === view.defaultBranch
        ? undefined
        : propose(h, model, view),
    );
};

/**
 * Open a Change Request for this branch.
 *
 * Pushed first, signed with the browser's key, and read back from the
 * projection — the order `Propose` runs them in, which is the honest one.
 */
const propose = (h: H, model: Model, view: CodeView) =>
  modal(
    h,
    model,
    "propose",
    "gp-propose",
    (dialog) =>
      dialog
        .trigger(
          h.button
            .class("gp-btn-primary")
            .attr("data-dialog-trigger", "propose")
            .attr("type", "button")
            .disabled(model.codeScreen.syncing)
            .attr(
              "title",
              `Push ${view.ref} and open a Change Request against ${view.defaultBranch ?? ""}`,
            ),
        )
        .children("Propose"),
    (dialog) => [
      dialog.title(h.h2.class("gp-dialog-title")).children(`Propose ${view.ref}`),
      dialog
        .description(h.p.class("gp-dialog-hint"))
        .children(
          `Pushes the branch, then opens a Change Request against ${view.defaultBranch ?? ""} — signed with this browser's key.`,
        ),
      h.form.on("submit", AppMessage.SubmittedPropose()).children(
        h.label.class("gp-field-label").attr("for", "gp-propose-title").children("Title"),
        h.input
          .id("gp-propose-title")
          .class("gp-input")
          .attr("name", "title")
          .attr("required", "")
          .attr("autocomplete", "off")
          .attr("placeholder", "What this changes")
          .value(model.codeScreen.proposeTitle)
          .on("input", ({ value }) => AppMessage.ChangedProposeField({ field: "title", value })),
        h.label.class("gp-field-label").attr("for", "gp-propose-desc").children("Description"),
        h.textarea
          .id("gp-propose-desc")
          .class("gp-textarea")
          .attr("name", "desc")
          .attr("rows", "3")
          .attr("placeholder", "Why, and anything a reviewer should know…")
          .value(model.codeScreen.proposeDescription)
          .on("input", ({ value }) => AppMessage.ChangedProposeField({ field: "desc", value })),
        model.codeScreen.syncNotice === null
          ? undefined
          : h.p.class("gp-notice").attr("role", "alert").children(model.codeScreen.syncNotice),
        h.div
          .class("gp-dialog-actions")
          .children(
            h.button
              .class("gp-btn-primary")
              .attr("type", "submit")
              .disabled(model.codeScreen.syncing)
              .children("Open Change Request"),
          ),
      ),
    ],
  );

const commitBar = (h: H, model: Model, view: CodeView, head: HeadCommit) =>
  h.button
    .class("gp-commit-bar")
    .attr("type", "button")
    .attr("title", "Recent commits")
    .attr("aria-expanded", model.codeScreen.panel === "commits" ? "true" : "false")
    .disabled(view.offline)
    .on("click", AppMessage.ClickedCommitPanel())
    .children(
      h.span.class("gp-avatar").children(head.avatar),
      h.span.class("gp-commit-author").children(head.author),
      h.span.class("gp-commit-subject").children(head.message),
      h.span.class("gp-commit-sha").children(head.sha),
      // The space is load-bearing: the bar reads as one sentence, and a sha
      // running straight into an age is a different string to anything
      // reading it — a person or a test.
      " ",
      h.span.children(head.when),
    );

/** Whichever history panel is open: the branch's commits, or one file's. */
const panel = (h: H, model: Model) => {
  if (model.codeScreen.panel === "none") return undefined;
  const files = model.codeScreen.panel === "filelog";
  return h.div.class("gp-panel-card gp-history-panel").children(
    AsyncData.match(model.codeScreen.history, {
      onIdle: () =>
        h.div.class("gp-empty").children(files ? "Loading file history…" : "Loading history…"),
      onLoading: () =>
        h.div.class("gp-empty").children(files ? "Loading file history…" : "Loading history…"),
      onRefreshing: () => h.div.class("gp-empty").children("Loading history…"),
      onFailure: (reason) => h.div.class("gp-empty").children(reason),
      onStale: ({ data }) => rows(h, model, data, files),
      onSuccess: (data) => rows(h, model, data, files),
    }),
    files ? undefined : bisectNotice(h, model),
  );
};

const rows = (
  h: H,
  model: Model,
  history: readonly {
    readonly oid: string;
    readonly subject: string;
    readonly author: string;
    readonly when: string;
  }[],
  files: boolean,
) => {
  if (history.length === 0) {
    return h.div
      .class("gp-empty")
      .children(files ? "No commits touch this file." : "No history to show.");
  }
  return h.div.children(
    history.map((entry) =>
      files
        ? h.button
            .key(entry.oid)
            .class("gp-list-row gp-filelog-row")
            .attr("type", "button")
            .attr("data-current", model.codeScreen.at === entry.oid ? "" : undefined)
            .on("click", AppMessage.ClickedHistoryRow({ oid: entry.oid }))
            .children(
              h.span.class("gp-sha").children(entry.oid.slice(0, 7)),
              h.span.children(entry.subject),
            )
        : h.div
            .key(entry.oid)
            .class("gp-list-row")
            .children(
              h.span.class("gp-sha").children(entry.oid.slice(0, 7)),
              h.span.children(entry.subject),
              h.span.class("gp-when").children(`${entry.author} · ${entry.when}`),
              h.span.class("gp-row-actions").children(
                h.button
                  .class("gp-link-btn")
                  .attr("type", "button")
                  .attr("title", `Replay this commit onto ${viewOf(model).ref}`)
                  .disabled(model.codeScreen.syncing || !writable(viewOf(model)))
                  .on("click", AppMessage.ClickedCherryPick({ commit: entry.oid }))
                  .children("pick"),
                h.button
                  .class("gp-link-btn")
                  .attr("type", "button")
                  .attr("title", "Mark good for bisect")
                  .disabled(viewOf(model).offline)
                  .on("click", AppMessage.MarkedBisect({ commit: entry.oid, as: "good" }))
                  .children("good"),
                h.button
                  .class("gp-link-btn")
                  .attr("type", "button")
                  .attr("title", "Mark bad for bisect")
                  .disabled(viewOf(model).offline)
                  .on("click", AppMessage.MarkedBisect({ commit: entry.oid, as: "bad" }))
                  .children("bad"),
              ),
            ),
    ),
  );
};

/** What the marks so far imply: a commit to test, or the first bad one. */
const bisectNotice = (h: H, model: Model) => {
  const answer = model.codeScreen.bisect?.answer ?? null;
  if (answer === null) return undefined;
  return h.p
    .class("gp-notice")
    .children(
      answer.kind === "found"
        ? `bisect: first bad commit is ${answer.commit.slice(0, 7)}`
        : `bisect: test ${answer.commit.slice(0, 7)} — about ${String(answer.steps)} step(s) left`,
      " ",
      h.button
        .class("gp-link-btn")
        .attr("type", "button")
        .on("click", AppMessage.ClickedResetBisect())
        .children("reset"),
    );
};

/** The read-only banner while the pane shows an old revision. */
const atBanner = (h: H, model: Model, view: CodeView) => {
  const at = model.codeScreen.at;
  if (view.selected === null || at === null) return undefined;
  return h.p
    .class("gp-notice")
    .attr("data-history", "")
    .children(
      `Viewing ${view.selected} at ${at.slice(0, 7)} — read-only. `,
      h.button
        .class("gp-link-btn")
        .attr("type", "button")
        .on("click", AppMessage.ClickedBackToTip())
        .children("Back to tip"),
    );
};

/**
 * The commit bar under the editable pane: message and Commit.
 *
 * The content itself lives in the source host above, and the draft in the
 * Model. Cancel and delete sit in the card head beside the filename, where the
 * pencil that opened the session was.
 */
const editorBar = (h: H, model: Model, view: CodeView) =>
  h.div.children(
    model.codeScreen.editError === null
      ? undefined
      : h.p.class("gp-notice").attr("data-error", "").children(model.codeScreen.editError),
    h.div.class("gp-editor-bar").children(
      h.input
        .class("gp-input gp-editor-message")
        .attr("aria-label", "Commit message")
        .attr(
          "placeholder",
          model.codeScreen.newPath !== null
            ? "commit message"
            : `update ${view.selected ?? "this file"}`,
        )
        .attr("autocomplete", "off")
        .value(model.codeScreen.message)
        .on("input", ({ value }) => AppMessage.ChangedCommitMessage({ message: value })),
      h.button
        .class("gp-btn-primary")
        .attr("type", "button")
        .disabled(model.codeScreen.saving)
        .on("click", AppMessage.ClickedSave())
        .children(model.codeScreen.saving ? "Committing…" : "Commit"),
    ),
  );

/**
 * The diff behind the ± toggle.
 *
 * Editing, it is the draft against the blob it opened from — a new file
 * against no old side at all, which renders as pure addition. Viewing, there
 * is nothing to compare the file to yet, and saying so beats hiding the pane
 * and showing an empty card, which is what a bare toggle would do.
 */
const diffReview = (h: H, model: Model, view: CodeView, name: string) => {
  if (model.codeScreen.mode !== "edit") {
    return h.div
      .class("gp-empty")
      .children("Nothing to compare — open the editor to review a change.");
  }
  if (model.codeScreen.draft === (view.content ?? "")) {
    return h.div.class("gp-empty").children("No changes yet.");
  }
  // Keyed like the source host beside it: a name that is being typed is not
  // an identity, and rebuilding this one per keystroke means a dynamic import
  // and a Shiki pass per character. The mount takes `path` for its grammar and
  // captures it once, which is the same trade made there.
  const identity =
    model.codeScreen.newPath === null
      ? `review:${name}:${model.theme}:${String(model.codeScreen.draft.length)}`
      : `review:__new:${String(model.codeScreen.session)}:${model.theme}:${String(model.codeScreen.draft.length)}`;
  return h.div
    .key(identity)
    .class("gp-diff-review-host gp-diff-host")
    .onMount(
      PierreDiff({
        path: name,
        // A file being created has no old side; one being edited has the
        // blob it opened from, which is what the Model still holds.
        oldContents: model.codeScreen.newPath === null ? (view.content ?? "") : null,
        newContents: model.codeScreen.draft,
        theme: model.theme,
      }),
    );
};

const fileCard = (h: H, model: Model, view: CodeView) => {
  const editing = model.codeScreen.mode === "edit";
  const creating = model.codeScreen.newPath !== null;
  const loading = AsyncData.isLoading(model.codeScreen.view);
  const name = creating
    ? model.codeScreen.newPath === ""
      ? "untitled"
      : (model.codeScreen.newPath ?? "untitled")
    : (view.selected ?? "untitled");
  return h.div.class("gp-card gp-file-card").children(
    h.div.class("gp-card-head").children(
      icon.document_(h),
      creating
        ? h.input
            .class("gp-input gp-editor-path")
            .attr("placeholder", "path/to/file.md")
            .attr("aria-label", "New file path")
            .attr("autocomplete", "off")
            .attr("spellcheck", "false")
            .value(model.codeScreen.newPath ?? "")
            .on("input", ({ value }) => AppMessage.ChangedNewFilePath({ path: value }))
        : h.span.children(view.selected ?? "—"),
      h.button
        .class("gp-icon-btn")
        .attr("type", "button")
        .attr("title", "File history")
        .attr("aria-label", "File history")
        .attr("data-active", model.codeScreen.panel === "filelog" ? "" : undefined)
        .disabled(view.offline || loading || view.selected === null || creating)
        .on("click", AppMessage.ClickedFileLogPanel())
        .children(icon.clock(h, 14)),
      h.button
        .class("gp-icon-btn")
        .attr("type", "button")
        .attr("data-tight", "")
        .attr(
          "title",
          model.codeScreen.diffing
            ? "Back to the file"
            : editing
              ? "Review changes as a diff"
              : "Diff against the previous version",
        )
        .attr("aria-label", "Review changes")
        .attr("data-active", model.codeScreen.diffing ? "" : undefined)
        .disabled(
          view.offline ||
            loading ||
            model.codeScreen.saving ||
            (!editing && view.selected === null),
        )
        .on("click", AppMessage.ToggledDiffReview())
        .children(icon.diff(h, 14)),
      editing
        ? [
            creating
              ? undefined
              : h.button
                  .class("gp-icon-btn")
                  .attr("type", "button")
                  .attr("data-tight", "")
                  .attr("title", "Remove this file in a new commit")
                  .attr("aria-label", "Delete file")
                  .disabled(model.codeScreen.saving)
                  .on("click", AppMessage.ClickedDeleteFile())
                  .children(icon.trash(h, 14)),
            h.button
              .class("gp-icon-btn")
              .attr("type", "button")
              .attr("data-tight", "")
              .attr("title", "Cancel editing")
              .attr("aria-label", "Cancel editing")
              .disabled(model.codeScreen.saving)
              .on("click", AppMessage.ClickedCancelEdit())
              .children(icon.close(h, 14)),
          ]
        : h.button
            .class("gp-icon-btn")
            .attr("type", "button")
            .attr("data-tight", "")
            .attr(
              "title",
              Code.unreachable(view)
                ? "Read-only — the git+ API is not reachable"
                : view.pending
                  ? "Reading the repository…"
                  : !writable(view)
                    ? "Select or create a branch to edit"
                    : model.codeScreen.at !== null
                      ? "Read-only — viewing an old commit"
                      : model.codeScreen.unreadable
                        ? "This file could not be read"
                        : "Edit file",
            )
            .attr("aria-label", "Edit file")
            .disabled(
              !writable(view) ||
                loading ||
                view.selected === null ||
                model.codeScreen.at !== null ||
                model.codeScreen.unreadable,
            )
            .on("click", AppMessage.ClickedEdit())
            .children(icon.pencil(h, 14)),
    ),
    atBanner(h, model, view),
    loading
      ? h.div.class("gp-empty").children("Loading…")
      : [
          // Keyed on what the surface *is*: a different file, a different
          // revision of it, a different mode or a different palette is a
          // different instance, and the library rebuilds rather than being
          // patched underneath. Mount arguments are captured once, at
          // mount, so the blob's arrival has to change this key — otherwise
          // the pane keeps the empty text it was mounted with while the
          // request was still out.
          //
          // The draft is deliberately *not* in it: in edit mode the Model
          // tracks every keystroke, and remounting on each one would take
          // the caret with it. A new file's *path* is the same hazard —
          // typed a character at a time into a field beside this one, while
          // the editor pulls the caret into itself on mount — so a file
          // being created is keyed on its editing *session* instead, and on
          // nothing else. Not the name, which is being typed; not another
          // file's blob, whose late arrival would remount this one. The
          // session is what makes a second "+" a second editor rather than
          // the first one still showing an abandoned draft. The cost is
          // that a file being created has no grammar until it is saved and
          // reopened.
          h.div
            .key(
              creating
                ? `__new:${String(model.codeScreen.session)}:${model.theme}`
                : `${name}:${String(editing)}:${model.theme}:${model.codeScreen.at ?? ""}:${Code.fingerprint(view.content)}`,
            )
            .class("gp-source-host gp-diff-host")
            .attr("hidden", model.codeScreen.diffing ? "" : undefined)
            .onMount(
              PierreSource({
                name,
                contents: editing ? model.codeScreen.draft : (view.content ?? ""),
                editable: editing,
                theme: model.theme,
              }),
            ),
          model.codeScreen.diffing ? diffReview(h, model, view, name) : undefined,
          editing ? editorBar(h, model, view) : undefined,
        ],
  );
};

/**
 * `notice` is the shell's explanation of a bad address.
 *
 * Handed in rather than read here: every other screen gets it from the column
 * the shell wraps it in, and Code supplies its own column — so the one thing
 * it has to carry across is this.
 */
export const view = (model: Model, h: H, notice: View.Input<AppMessage>) => {
  const current = viewOf(model);
  const viewer = AsyncData.getOrElse(model.viewer, () => null);
  // Two columns of the shell, not one. A view returns one element, so this
  // wrapper carries `display: contents` (see `base.css`) and the explorer and
  // the content become the flex items the design's layout assumes.
  return h.div.class("gp-code").children(
    explorer(h, model, current),
    h.div.class("gp-main").children(
      h.header.class("gp-repo-header").children(
        h.div.class("gp-breadcrumb").children(
          h.span.class("gp-breadcrumb-owner").children("git-plus"),
          h.span.class("gp-breadcrumb-sep").children("/"),
          h.span.class("gp-breadcrumb-name").children(model.repo),
          h.span
            .class("gp-pill-outline")
            .attr("title", viewer?.why ?? "")
            .children(viewer?.member === true ? "Member" : "Public"),
        ),
        h.div
          .class("gp-repo-actions")
          .children(
            syncControls(h, model, current),
            branchMenu(h, model, current),
            clone(h, model, model.cloneUrl),
          ),
      ),
      h.div
        .class("gp-screen gp-screen--code")
        .children(
          notice,
          Code.unreachable(current)
            ? h.p
                .class("gp-notice")
                .children(`Showing the design's sample repository — ${current.reason}.`)
            : undefined,
          model.codeScreen.syncNotice === null
            ? undefined
            : h.p.class("gp-notice").children(model.codeScreen.syncNotice),
          current.head === null ? undefined : commitBar(h, model, current, current.head),
          panel(h, model),
          fileCard(h, model, current),
        ),
    ),
  );
};
