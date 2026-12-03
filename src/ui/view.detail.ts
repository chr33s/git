/**
 * Task / Change Request detail.
 *
 * One screen for both, because a Change Request is a Task with a diff
 * attached: the title, description, subtasks, discussion and meta sidebar are
 * the Task half and always render; the refs, tabs, commits, checks and merge
 * state are the Change Request half and appear only when there is a proposed
 * change.
 *
 * The Diff tab is wired to the live server, and `@pierre/diffs` draws it
 * through a Mount — the library owns that subtree, so the view declares an
 * empty host and names the file. When the refs are not in the repository (the
 * fixture Change Requests name branches that only exist in the design) the tab
 * falls back to the design's own diff and says so.
 */
import { Schema } from "effect";
import type { Html } from "effect/ui/html";
import { makeTabs } from "effect/ui/kit";

import * as AsyncData from "./async-data.ts";
import * as icon from "./icon.ts";
import { type ChangeRequest, isChangeRequest, type Task, type Thread } from "./model.ts";
import { AppMessage } from "./app.message.ts";
import { AppRoute } from "./app.route.ts";
import type { Model } from "./app.model.ts";
import { PierreDiff } from "./mount.pierre-diff.ts";
import { kindChip, statusPill } from "./view.tasks.ts";
import * as Tasks from "./task.ts";

type H = Html.H<AppMessage>;

const TABS = ["conversation", "diff", "commits", "checks"] as const;

/** Typed by the same literals as `ChangedDetailTab`, so `Selected` needs no narrowing. */
const DetailTabs = makeTabs({ value: Schema.Literals(TABS) });

/** Only reachable if the fixtures are emptied; keeps the screen total. */
const EMPTY: Task = {
  id: "—",
  kind: "Task",
  title: "Not found",
  status: "Todo",
  avatar: "··",
  desc: "",
  assignees: [],
  labels: [],
  comments: [],
  updated: "",
};

/**
 * Which task this route is about.
 *
 * An id the list does not hold shows the placeholder, not some other task: a
 * freshly opened Change Request is one the projection has not delivered yet,
 * and drawing a different task under its address would be a lie the reader
 * cannot see through.
 */
const taskOf = (model: Model): Task => {
  const id = model.route._tag === "Detail" ? model.route.params.id : "";
  return Tasks.byId(model.tasks.tasks, id) ?? EMPTY;
};

/**
 * Every task below this one, so the move control cannot offer a descendant.
 *
 * Cycle-guarded like `ancestorsOf`, and for the reason given there: this list
 * also holds fixtures and tab-local moves that never went near the hub, and a
 * walk that trusted the data would hang the tab rather than misdraw one row.
 */
const descendants = (
  tasks: readonly Task[],
  task: Task,
  seen: Set<string> = new Set(),
): readonly string[] => {
  const out: string[] = [];
  for (const childId of task.children ?? []) {
    if (seen.has(childId)) continue;
    seen.add(childId);
    out.push(childId);
    const child = Tasks.byId(tasks, childId);
    if (child !== undefined) out.push(...descendants(tasks, child, seen));
  }
  return out;
};

const comment = (
  h: H,
  entry: {
    readonly avatar: string;
    readonly author: string;
    readonly when: string;
    readonly text: string;
  },
) =>
  h.div
    .class("gp-comment")
    .children(
      h.span.class("gp-avatar").attr("data-size", "lg").children(entry.avatar),
      h.div.children(
        h.div
          .class("gp-comment-head")
          .children(
            h.span.class("gp-comment-author").children(entry.author),
            h.span.class("gp-comment-when").children(entry.when),
          ),
        h.div.class("gp-comment-body").children(entry.text),
      ),
    );

const diffPanel = (h: H, model: Model, cr: ChangeRequest) => {
  const state = model.detailScreen.diff;
  const mine = model.detailScreen.diffFor === cr.id;
  if (!mine || AsyncData.isLoading(state) || AsyncData.isIdle(state)) {
    return h.div.class("gp-panel-card").children(h.div.class("gp-empty").children("Loading diff…"));
  }

  const held = AsyncData.getData(state);
  if (held._tag === "Some") {
    const files = held.value;
    if (files.length === 0) {
      return h.div
        .class("gp-panel-card")
        .children(h.div.class("gp-empty").children("No textual changes."));
    }
    return h.div.children(
      files.map((file) =>
        h.div
          .key(file.path)
          .class("gp-panel-card")
          .children(
            h.div.class("gp-diff-file-head").children(
              h.span.children(file.path),
              h.span
                .class("gp-diff-state")
                .style({
                  "--gp-status-color": `var(--gp-${file.status === "removed" ? "red" : file.status === "added" ? "accent" : "amber"})`,
                })
                .children(file.status),
            ),
            // The library owns this subtree; the mount owns its lifetime. The
            // key is everything the renderer was built from, because mount
            // arguments are captured once at insert: a re-render with a new
            // palette or a re-fetched side would otherwise leave the old
            // instance in place, painting the previous theme and the previous
            // diff under the current one's heading.
            h.div
              .key(
                `${file.path}:${model.theme}:${String(file.oldContents?.length ?? -1)}:${String(file.newContents?.length ?? -1)}`,
              )
              .class("gp-diff-host")
              .attr("data-diff-host", file.path)
              .onMount(
                PierreDiff({
                  path: file.path,
                  oldContents: file.oldContents,
                  newContents: file.newContents,
                  theme: model.theme,
                }),
              ),
          ),
      ),
    );
  }

  // The fixture rendering: the design's own diff, line for line.
  const reason = AsyncData.getError(state);
  return h.div.children(
    reason._tag === "Some"
      ? h.p.class("gp-notice").children(`Showing the design's sample diff — ${reason.value}.`)
      : undefined,
    h.div.class("gp-panel-card").children(
      h.div.class("gp-diff-file-head").children(h.span.children(cr.diffFile)),
      h.div.class("gp-diff-static").children(
        // Only the text span preserves whitespace, and the row is a flex
        // container: a template's own newlines would be whitespace-only
        // nodes there, dropped rather than rendered as leading spaces.
        cr.diff.map((line) =>
          h.div
            .class("gp-diff-line")
            .attr("data-kind", line.kind)
            .children(
              h.span.class("gp-diff-num").children(String(line.n)),
              h.span.class("gp-diff-text").children(line.text),
            ),
        ),
      ),
    ),
  );
};

const review = (h: H, model: Model, cr: ChangeRequest) => {
  const state = cr.review.merged === true ? "merged" : cr.review.ok ? "ready" : "blocked";
  const acting = model.detailScreen.acting;
  const verbs = cr.hub === true && cr.review.merged !== true;
  return h.div.children(
    h.div.class("gp-review").children(
      h.span.class("gp-review-dot").attr("data-ok", cr.review.ok ? "" : undefined),
      h.div.children(
        h.div.class("gp-review-headline").children(cr.review.headline),
        h.div.class("gp-review-detail").children(cr.review.detail),
      ),
      verbs &&
        h.button
          .class("gp-btn-quiet")
          .attr("type", "button")
          .attr("title", "Approve the proposed revision, signed with this browser's key")
          .disabled(acting)
          .on("click", AppMessage.ClickedReview({ decision: "approve" }))
          .children("Approve"),
      verbs &&
        h.button
          .class("gp-btn-quiet")
          .attr("type", "button")
          .attr("title", "Request changes to the proposed revision")
          .disabled(acting)
          .on("click", AppMessage.ClickedReview({ decision: "reject" }))
          .children("Request changes"),
      h.button
        .class("gp-merge-btn")
        .attr("type", "button")
        .attr("data-state", state)
        .disabled(state !== "ready" || acting)
        .on("click", AppMessage.ClickedMerge())
        .children(cr.review.action),
    ),
    model.detailScreen.notice === null
      ? undefined
      : h.p
          .class("gp-notice")
          .attr("role", "alert")
          .attr("data-error", "")
          .children(model.detailScreen.notice),
  );
};

const changeRequest = (h: H, model: Model, cr: ChangeRequest) =>
  h.div.children(
    h.div
      .class("gp-refs")
      .children(
        h.span.class("gp-ref").attr("data-source", "").children(cr.sourceRef),
        icon.arrowRight(h),
        h.span.class("gp-ref").children(cr.targetRef),
      ),
    DetailTabs(h, {
      key: "detail-tabs",
      props: {
        value: model.detailScreen.tab,
        tabs: TABS.map((value) => ({ value })),
        // Every panel stays in the tree, hidden, as before: the Diff tab's
        // mounts and the Conversation form keep their state across tabs.
        keepMounted: true,
        activateOnFocus: true,
      },
      onEmit: { Selected: ({ value }) => AppMessage.ChangedDetailTab({ tab: value }) },
      view: (tabs) => {
        const panel = (id: (typeof TABS)[number]) =>
          tabs
            .panel({ element: h.div, value: id })
            ?.class("gp-tabpanel")
            .attr("data-tab-panel", "")
            .attr("value", id);
        const tab = (id: (typeof TABS)[number]) =>
          tabs.tab({ element: h.button.class("gp-tab").attr("value", id), value: id });
        return tabs
          .root(h.div.class("gp-tabs").attr("aria-label", "Change request"))
          .children(
            tabs
              .list(h.div.class("gp-tablist"))
              .children(
                tab("conversation").children("Conversation"),
                tab("diff").children("Diff ", h.span.class("gp-tab-count").children(cr.diffStat)),
                tab("commits").children(
                  "Commits ",
                  h.span.class("gp-tab-count").children(cr.commitCount),
                ),
                tab("checks").children("Checks"),
              ),
            panel("conversation")?.children(review(h, model, cr)),
            panel("diff")?.children(diffPanel(h, model, cr)),
            panel("commits")?.children(
              h.div
                .class("gp-panel-card")
                .children(
                  cr.commits.map((held) =>
                    h.div
                      .class("gp-list-row")
                      .children(
                        h.span.class("gp-sha").children(held.sha),
                        h.span.children(held.msg),
                        h.span.class("gp-when").children(held.when),
                      ),
                  ),
                ),
            ),
            panel("checks")?.children(
              h.div
                .class("gp-panel-card")
                .children(
                  cr.checks.map((check) =>
                    h.div
                      .class("gp-list-row")
                      .children(
                        h.span.class("gp-check-dot").attr("data-ok", check.ok ? "" : undefined),
                        h.span.children(check.name),
                        h.span.class("gp-when").children(check.detail),
                      ),
                  ),
                ),
            ),
          );
      },
    }),
  );

const subtasks = (h: H, model: Model, task: Task) => {
  const children = (task.children ?? [])
    .map((id) => Tasks.byId(model.tasks.tasks, id))
    .filter((child): child is Task => child !== undefined);
  if (children.length === 0) return undefined;
  return h.div.children(
    h.h2.class("gp-section-label").children("Subtasks"),
    h.div.class("gp-panel-card").children(
      children.map((child) =>
        h.button
          .key(child.id)
          .class("gp-subtask-row")
          .attr("type", "button")
          .on("click", AppMessage.ClickedTask({ id: child.id }))
          .children(
            kindChip(h, child),
            h.span.class("gp-id").children(child.id),
            h.span.class("gp-subtask-title").children(child.title),
            statusPill(h, child),
          ),
      ),
    ),
  );
};

/**
 * A hub task's lease, and its end: claim it, let it go, close it. The fixture
 * tasks have no lease to speak of, so they show nothing here.
 */
const lifecycle = (h: H, model: Model, task: Task) => {
  if (task.hub !== true || task.kind !== "Task" || task.status === "Done") return undefined;
  const claimed = task.status === "In progress";
  const acting = model.detailScreen.acting;
  const verb = (label: string, action: "claim" | "release" | "complete" | "abandon") =>
    h.button
      .class("gp-btn-quiet")
      .attr("type", "button")
      .disabled(acting)
      .on("click", AppMessage.ClickedTaskAction({ action }))
      .children(label);
  return h.div.children(
    h.div
      .class("gp-panel-card gp-task-actions")
      .children(
        h.span.class("gp-field-label").children(claimed ? "Claimed" : "Available"),
        verb(claimed ? "Release" : "Claim", claimed ? "release" : "claim"),
        verb("Complete", "complete"),
        verb("Abandon", "abandon"),
      ),
    model.detailScreen.taskNotice === null
      ? undefined
      : h.p.class("gp-notice").attr("role", "alert").children(model.detailScreen.taskNotice),
  );
};

/**
 * One review thread: its conversation, its state, and the two verbs a reader
 * has — answer it, or settle it. Hub Change Requests only; the fixtures keep
 * the flat discussion they were designed with.
 */
const threadCard = (h: H, model: Model, thread: Thread) =>
  h.div
    .key(thread.id)
    .class("gp-panel-card gp-thread")
    .attr("data-resolved", thread.resolved ? "" : undefined)
    .children(
      h.div.class("gp-thread-head").children(
        h.span.class("gp-thread-path").children(thread.path ?? "conversation"),
        h.span.class("gp-thread-state").children(thread.resolved ? "resolved" : "open"),
        h.button
          .class("gp-btn-quiet")
          .attr("type", "button")
          .disabled(model.detailScreen.acting)
          .on(
            "click",
            AppMessage.ClickedThreadResolve({
              thread: thread.id,
              resolved: !thread.resolved,
            }),
          )
          .children(thread.resolved ? "Reopen" : "Resolve"),
      ),
      thread.comments.map((entry) => comment(h, entry)),
      h.form
        .class("gp-thread-reply")
        .on("submit", AppMessage.SubmittedThreadReply({ thread: thread.id }))
        .children(
          h.input
            .class("gp-input")
            .attr("name", "reply")
            .attr("placeholder", "Reply in this thread…")
            .attr("autocomplete", "off")
            .value(model.detailScreen.replies[thread.id] ?? "")
            .on("input", ({ value }) =>
              AppMessage.ChangedThreadDraft({ thread: thread.id, text: value }),
            ),
        ),
    );

/**
 * The comment form — or, for a live hub Task, the honest absence of one.
 *
 * Task and pull-request ids share one shape, so a task comment written into
 * the pull-request namespace would *create* a ghost Change Request ref; and a
 * tab-local comment on live repository state would vanish on reload while
 * looking canonical. Until a task-comment event exists in the protocol, saying
 * so beats either lie.
 */
const commentForm = (h: H, model: Model, task: Task) => {
  if (task.hub === true && !isChangeRequest(task)) {
    return h.p
      .class("gp-notice")
      .children(
        "Live task discussion is not part of the hub protocol yet — there is no signed task-comment event for this browser to append, so commenting is off rather than written somewhere it does not belong.",
      );
  }
  return h.form
    .class("gp-comment-form")
    .on("submit", AppMessage.SubmittedComment())
    .children(
      h.textarea
        .class("gp-textarea")
        .attr("name", "text")
        .attr("rows", "3")
        .attr("required", "")
        .attr("placeholder", "Leave a comment…")
        .attr("aria-label", "Leave a comment")
        .value(model.detailScreen.comment)
        .on("input", ({ value }) => AppMessage.ChangedCommentDraft({ text: value })),
      h.div
        .class("gp-comment-actions")
        .children(
          h.button
            .class("gp-btn-primary")
            .attr("type", "submit")
            .disabled(model.detailScreen.acting)
            .children("Comment"),
        ),
    );
};

const meta = (h: H, model: Model, task: Task) => {
  // One chain, outermost first. Rendering the release and the parent as two
  // rows said the same thing twice for anything filed straight under a
  // release, and claimed two relationships where the hub records one edge.
  const chain = Tasks.ancestorsOf(model.tasks.tasks, task);
  // Nothing may be filed under its own descendants, and nothing under itself —
  // offering either would only earn a refusal from the hub.
  const under = new Set<string>([task.id, ...descendants(model.tasks.tasks, task)]);
  return h.aside.class("gp-meta").children(
    h.div.children(
      h.div.class("gp-meta-label").children("Assignees"),
      task.assignees.map((person) =>
        h.div
          .class("gp-assignee")
          .children(
            h.span.class("gp-avatar").attr("data-size", "sm").children(person.avatar),
            h.span.children(person.name),
          ),
      ),
    ),
    h.div.children(
      h.div.class("gp-meta-label").children("Labels"),
      h.div.class("gp-labels").children(
        task.labels.map((label) =>
          h.span
            .class("gp-label")
            .style({ "--gp-label-color": `var(--gp-${label.hue})` })
            .children(label.name),
        ),
      ),
    ),
    h.div.children(
      h.div.class("gp-meta-label").children("Belongs to"),
      chain.length === 0
        ? h.div.class("gp-meta-value").children("—")
        : h.div.class("gp-crumbs").children(
            chain.flatMap((ancestor, index) => [
              // Siblings, not wrapped per crumb: the last crumb is the last button of its parent.
              ...(index === 0
                ? []
                : [
                    h.span
                      .key(`sep-${ancestor.id}`)
                      .class("gp-crumb-sep")
                      .attr("aria-hidden", "true")
                      .children("›"),
                  ]),
              h.button
                .key(ancestor.id)
                .class("gp-parent-link")
                .attr("type", "button")
                .attr("title", ancestor.id)
                .on("click", AppMessage.ClickedTask({ id: ancestor.id }))
                .children(ancestor.title),
            ]),
          ),
      h.select
        .class("gp-meta-select")
        .attr("aria-label", "Move this task")
        .disabled(model.detailScreen.acting)
        .value(task.parent ?? "")
        .on("change", ({ value }) => AppMessage.ChangedTaskParent({ parent: value }))
        .children(
          h.option.attr("value", "").children("Belongs to nothing"),
          model.tasks.tasks
            .filter((candidate) => !under.has(candidate.id))
            .map((candidate) =>
              h.option.attr("value", candidate.id).children(`${candidate.id} — ${candidate.title}`),
            ),
        ),
      model.detailScreen.moveNotice === null
        ? undefined
        : h.p.class("gp-notice").attr("role", "alert").children(model.detailScreen.moveNotice),
    ),
  );
};

export const view = (model: Model, h: H) => {
  const task = taskOf(model);
  const cr = isChangeRequest(task) ? task : null;
  return h.div.class("gp-screen gp-screen--flush").children(
    h.div.class("gp-detail").children(
      h.div.class("gp-detail-main").children(
        h.button
          .class("gp-back")
          .attr("type", "button")
          .on("click", AppMessage.ClickedNavigate({ route: AppRoute.Tasks() }))
          .children(icon.chevronLeft(h), " Tasks"),
        h.div
          .class("gp-detail-eyebrow")
          .children(
            kindChip(h, task),
            h.span.class("gp-id").children(task.id),
            statusPill(h, task),
          ),
        h.h1.class("gp-detail-title").children(task.title),
        h.p.class("gp-detail-desc").children(task.desc),
        cr === null ? undefined : changeRequest(h, model, cr),
        subtasks(h, model, task),
        lifecycle(h, model, task),
        h.h2.class("gp-section-label").children("Discussion"),
        task.threads !== undefined && task.threads.length > 0
          ? task.threads.map((thread) => threadCard(h, model, thread))
          : task.comments.map((entry) => comment(h, entry)),
        commentForm(h, model, task),
      ),
      meta(h, model, task),
    ),
  );
};
