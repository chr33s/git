/**
 * The Tasks list.
 *
 * One hierarchy holding both Tasks and Change Requests, because a Change
 * Request is a Task with a diff attached rather than a parallel entity — so
 * splitting them into two lists would misrepresent the model.
 *
 * The row treatment carries the Linear borrowings from the design conversation:
 * a status ring at the head of each row (solid once Done or Merged, outlined
 * otherwise), quiet coloured status text in place of a loud pill, and an
 * "updated …" stamp before it. Top-level rows drop the tree-glyph slot so the
 * kind chip sits 18px from the left edge, matching the avatar's 18px on the
 * right; children indent by 14px and keep the glyph.
 *
 * A view, not a component: it reads the Model and returns Html, and the only
 * thing it can do about a click is name a Message. Creation, filtering and
 * navigation all happen in `app.update.ts`, which is why nothing here is
 * async and nothing here touches the DOM.
 */
import type { Html } from "effect/ui/html";

import { isTerminal, ringToken, statusToken, type Task } from "./model.ts";
import { AppMessage } from "./app.message.ts";
import { AppRoute } from "./app.route.ts";
import type { Model } from "./app.model.ts";
import * as Tasks from "./task.ts";
import { modal, segmented } from "./view.controls.ts";

/** The kind chip: "Task" or "CR", tinted by kind. */
export const kindChip = <M>(h: Html.H<M>, task: Task) =>
  h.span.class("gp-kind").attr("data-kind", task.kind).children(task.kind);

/** The full status pill, used on detail screens. */
export const statusPill = <M>(h: Html.H<M>, task: Task) => {
  const token = statusToken(task.status);
  return h.span
    .class("gp-status")
    .style({
      "--gp-status-color": `var(--gp-${token})`,
      "--gp-status-rgb": `var(--gp-${token}-rgb)`,
    })
    .children(task.status);
};

const SEGMENTS: readonly { readonly value: Tasks.Filter; readonly label: string }[] = [
  { value: "all", label: "All" },
  { value: "tasks", label: "Tasks" },
  { value: "crs", label: "Change Requests" },
];

const row = (h: Html.H<AppMessage>, task: Task, depth: number) =>
  h.button
    .class("gp-task-row")
    .attr("type", "button")
    .attr("data-depth", String(depth))
    .on("click", AppMessage.ClickedTask({ id: task.id }))
    .children(
      depth > 0
        ? h.span.class("gp-task-glyph").attr("aria-hidden", "true").children("└")
        : undefined,
      h.span
        .class("gp-status-ring")
        .style({ "--gp-status-color": `var(--gp-${ringToken(task.status)})` })
        .attr("data-filled", isTerminal(task.status) ? "" : undefined)
        .attr("aria-hidden", "true"),
      kindChip(h, task),
      h.span.class("gp-id").children(task.id),
      h.span.class("gp-task-title").children(task.title),
      h.span.class("gp-task-meta").children(
        h.span.class("gp-task-updated").children(`updated ${task.updated}`),
        h.span
          .class("gp-status-quiet")
          .style({ "--gp-status-color": `var(--gp-${statusToken(task.status)})` })
          .children(task.status),
        h.span.class("gp-avatar").children(task.avatar),
      ),
    );

/**
 * The "New task" dialog.
 *
 * The kit Dialog owns the modality — trigger wiring, focus trap, Escape and
 * outside-press dismissal — and this owns only the form. The fields are Model
 * values rather than DOM state, so the composer survives a re-render and the
 * submit reads what the reader typed from the same place the view drew it.
 */
const newTask = (h: Html.H<AppMessage>, model: Model) =>
  modal(
    h,
    model,
    "newTask",
    "gp-new-task",
    (dialog) =>
      dialog
        .trigger(
          h.button
            .class("gp-btn-primary")
            .attr("data-dialog-trigger", "newTask")
            .attr("type", "button"),
        )
        .children("New task"),
    (dialog) => [
      dialog.title(h.h2.class("gp-dialog-title")).children("New task"),
      dialog
        .description(h.p.class("gp-dialog-hint"))
        .children(
          "Signed with this browser's key and appended to the repository's hub. If the repository refuses the key — it may not be a member yet — the task stays in this tab instead.",
        ),
      h.form.on("submit", AppMessage.SubmittedNewTask()).children(
        h.label.class("gp-field-label").attr("for", "gp-new-title").children("Title"),
        h.input
          .id("gp-new-title")
          .class("gp-input")
          .attr("name", "title")
          .attr("required", "")
          .attr("autocomplete", "off")
          .attr("placeholder", "What needs doing?")
          .value(model.tasksScreen.title)
          .on("input", ({ value }) => AppMessage.ChangedNewTaskTitle({ title: value })),
        h.label.class("gp-field-label").attr("for", "gp-new-parent").children("Belongs to"),
        h.select
          .id("gp-new-parent")
          .class("gp-input")
          .attr("name", "parent")
          .value(model.tasksScreen.parent)
          .on("change", ({ value }) => AppMessage.ChangedNewTaskParent({ parent: value }))
          .children(
            h.option.attr("value", "").children("Nothing"),
            model.tasks.tasks.map((candidate) =>
              h.option.attr("value", candidate.id).children(`${candidate.id} — ${candidate.title}`),
            ),
          ),
        h.label.class("gp-field-label").attr("for", "gp-new-desc").children("Description"),
        h.textarea
          .id("gp-new-desc")
          .class("gp-textarea")
          .attr("name", "desc")
          .attr("rows", "4")
          .attr("placeholder", "Context, constraints, links…")
          .value(model.tasksScreen.desc)
          .on("input", ({ value }) => AppMessage.ChangedNewTaskDescription({ desc: value })),
        h.div
          .class("gp-dialog-actions")
          .children(
            h.button
              .class("gp-btn-quiet")
              .attr("type", "button")
              .on("click", AppMessage.ClickedCancelNewTask())
              .children("Cancel"),
            h.button.class("gp-btn-primary").attr("type", "submit").children("Create task"),
          ),
      ),
    ],
  );

export const view = (model: Model, h: Html.H<AppMessage>) => {
  const groups = Tasks.groups(model.tasks.tasks, model.tasksScreen.filter);
  const empty = groups.every((group) => group.rows.length === 0);
  return h.div.class("gp-screen").children(
    model.tasks.liveNotice === null
      ? undefined
      : h.p.class("gp-notice").attr("data-error", "").children(model.tasks.liveNotice),
    h.div.class("gp-tasks-head").children(
      h.h1.class("gp-heading").children("Tasks"),
      segmented(h, {
        key: "taskFilter",
        label: "Filter by kind",
        value: model.tasksScreen.filter,
        options: SEGMENTS,
        pick: (filter) => AppMessage.PickedTaskFilter({ filter }),
      }),
      newTask(h, model),
    ),
    empty
      ? h.div.class("gp-empty").children("Nothing here.")
      : groups.flatMap((group) => [
          group.milestone === null
            ? undefined
            : h.button
                .class("gp-milestone-head")
                .attr("type", "button")
                .on(
                  "click",
                  AppMessage.ClickedNavigate({
                    route: AppRoute.Detail({ params: { id: group.milestone.id } }),
                  }),
                )
                .children(
                  h.span.class("gp-milestone-title").children(group.milestone.title),
                  h.span
                    .class("gp-milestone-count")
                    .children(
                      `${String(group.rows.filter(({ task }) => !isTerminal(task.status)).length)} open`,
                    ),
                ),
          h.div
            .class("gp-task-list")
            .children(group.rows.map(({ task, depth }) => row(h, task, depth))),
        ]),
  );
};
