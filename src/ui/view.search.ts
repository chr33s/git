/**
 * Search — what the rail's ⌘K field opens.
 *
 * One query, answered from both sides of the repository's split: Tasks and
 * Change Requests are a pure query over the Model, and file contents come
 * from the server's `POST /grep`, literal and case-insensitive because a
 * reader types text, not a regular expression.
 *
 * A task hit opens its detail; a code hit opens the Code screen on that file.
 * When the API cannot be reached the code section says so and the task
 * section still answers — half an answer, honestly labelled, beats none.
 */
import type { View } from "effect/ui";
import type { Html } from "effect/ui/html";

import * as AsyncData from "./async-data.ts";
import { statusToken, type Task } from "./model.ts";
import { AppMessage } from "./app.message.ts";
import type { CodeHits, Model } from "./app.model.ts";
import { kindChip } from "./view.tasks.ts";
import * as Tasks from "./task.ts";

const taskRow = (h: Html.H<AppMessage>, task: Task) =>
  h.button
    .class("gp-task-row gp-search-task-row")
    .attr("type", "button")
    .on("click", AppMessage.ClickedTask({ id: task.id }))
    .children(
      kindChip(h, task),
      h.span.class("gp-id").children(task.id),
      h.span.class("gp-task-title").children(task.title),
      h.span.class("gp-task-meta").children(
        h.span
          .class("gp-status-quiet")
          .style({ "--gp-status-color": `var(--gp-${statusToken(task.status)})` })
          .children(task.status),
      ),
    );

const taskHalf = (h: Html.H<AppMessage>, model: Model, query: string) => {
  const rows = Tasks.rows(model.tasks.tasks, "all", query);
  return h.div.children(
    h.h2.class("gp-section-label").children("Tasks"),
    rows.length === 0
      ? h.div.class("gp-empty").children(`No task titles or ids match “${query}”.`)
      : h.div.class("gp-task-list").children(rows.map(({ task }) => taskRow(h, task))),
  );
};

const hits = (h: Html.H<AppMessage>, found: CodeHits, query: string) =>
  found.matches.length === 0
    ? h.div.class("gp-empty").children(`No file contents match “${query}”.`)
    : h.div.children(
        h.div.class("gp-task-list").children(
          found.matches.map((match) =>
            h.button
              .class("gp-search-hit")
              .attr("type", "button")
              .on("click", AppMessage.ClickedCodeHit({ path: match.path }))
              .children(
                h.span
                  .class("gp-search-hit-path")
                  .children(
                    match.path,
                    h.span.class("gp-search-hit-line").children(`:${String(match.line)}`),
                  ),
                h.span.class("gp-search-hit-text").children(match.text.trim()),
              ),
          ),
        ),
        found.truncated
          ? h.p.class("gp-notice").children("More matches exist — the answer was capped.")
          : undefined,
      );

const codeHalf = (h: Html.H<AppMessage>, model: Model, query: string) =>
  h.div.children(
    h.h2.class("gp-section-label").children("Code"),
    AsyncData.match(model.searchScreen.code, {
      onIdle: (): View.Input<AppMessage> =>
        h.div.class("gp-empty").children("Searching file contents…"),
      onLoading: () => h.div.class("gp-empty").children("Searching file contents…"),
      onRefreshing: (found) => hits(h, found, query),
      onSuccess: (found) => hits(h, found, query),
      onStale: ({ data }) => hits(h, data, query),
      onFailure: (reason) =>
        h.p.class("gp-notice").children(`Code search needs the server — ${reason}.`),
    }),
  );

export const view = (model: Model, h: Html.H<AppMessage>) => {
  const query = model.query.trim();
  return h.div
    .class("gp-screen")
    .children(
      h.h1.class("gp-heading").children("Search"),
      query === ""
        ? h.div
            .class("gp-empty")
            .children("Type in the rail's search — ⌘K — to look across Tasks and file contents.")
        : [taskHalf(h, model, query), codeHalf(h, model, query)],
    );
};
