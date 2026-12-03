/**
 * Activity — a window of repository history as a calendar timeline.
 *
 * The design went through two shapes here: a plain event feed first, then the
 * calendar-style timeline the user supplied as a reference. This is the
 * second: a grid of day columns with a "now" marker on today.
 *
 * What sits on the grid depends on what the server can answer. Commits are
 * real, and a commit is a point in time rather than a span, so each occupies
 * its own day column and stacks with the others from that day; the design's
 * spanning bars belonged to Tasks, which have no HTTP surface yet. When the
 * API cannot be reached the screen falls back to the design's own Task
 * timeline and says so.
 *
 * The header controls work the same in both modes: the zoom segments set how
 * many days the window spans and ‹ › page it back and forth. All of that
 * arithmetic is in `activity.ts`; this only draws what it answers.
 */
import type { Html } from "effect/ui/html";

import * as AsyncData from "./async-data.ts";
import { byId, timeline } from "./fixtures.ts";
import { statusToken, type Task } from "./model.ts";
import { ago, initials } from "./time.ts";
import { AppMessage } from "./app.message.ts";
import type { Model, TimelineCommit } from "./app.model.ts";
import * as Activity from "./activity.ts";
import { segmented } from "./view.controls.ts";

const ZOOMS: ReadonlyArray<{ readonly value: Activity.Zoom; readonly label: string }> = [
  { value: "day", label: "Day" },
  { value: "week", label: "Week" },
  { value: "month", label: "Month" },
];

/** One real commit, in its own day column. */
const commitCard = (h: Html.H<AppMessage>, commit: TimelineCommit, at: Activity.Placement) =>
  h.div
    .class("gp-cal-event")
    .attr("data-point", "")
    .style({
      gridColumn: `${String(at.column)} / span 1`,
      gridRow: String(at.row),
      "--gp-status-color": "var(--gp-accent)",
    })
    .attr("title", `${commit.subject} — ${commit.author}`)
    .children(
      h.span
        .class("gp-cal-event-body")
        .children(
          h.span.class("gp-cal-event-title").children(commit.subject),
          h.span
            .class("gp-cal-event-meta")
            .children(`${commit.oid.slice(0, 7)} · ${initials(commit.author)} · ${ago(commit.at)}`),
        ),
    );

/** A fixture Task, laid out as the design draws it. */
const taskCard = (h: Html.H<AppMessage>, task: Task, at: Activity.Placement, epic: boolean) =>
  h.button
    .class("gp-cal-event")
    .attr("type", "button")
    .attr("data-epic", epic ? "" : undefined)
    .style({
      gridColumn: `${String(at.column)} / span ${String(at.span)}`,
      gridRow: String(at.row),
      "--gp-status-color": `var(--gp-${statusToken(task.status)})`,
    })
    .on("click", AppMessage.ClickedTask({ id: task.id }))
    .children(
      h.span
        .class("gp-cal-event-body")
        .children(
          h.span.class("gp-cal-event-title").children(task.title),
          h.span
            .class("gp-cal-event-meta")
            .children(epic ? `${task.id} · Epic · ${task.status}` : `${task.id} · ${task.status}`),
        ),
      epic
        ? h.span
            .class("gp-cal-avatars")
            .children(
              task.assignees.map((person) => h.span.class("gp-avatar").children(person.avatar)),
            )
        : undefined,
    );

/** The design's timeline, which is what an unreachable server leaves showing. */
const fixtureCards = (h: Html.H<AppMessage>, zoom: Activity.Zoom, offset: number) => {
  const cards: ReturnType<typeof taskCard>[] = [];
  for (const event of timeline) {
    const task = byId.get(event.id);
    if (task === undefined) continue;
    const at = Activity.placeFixture(zoom, offset, event);
    if (at === null) continue;
    cards.push(taskCard(h, task, at, event.epic === true));
  }
  return cards;
};

/**
 * The hub's sessions: what each agent was told and what came of it.
 *
 * Absent entirely until the hub answers — provenance is not something to fake
 * with fixtures.
 */
const sessions = (h: Html.H<AppMessage>, model: Model) => {
  if (model.tasks.sessions.length === 0) return undefined;
  return h.div.children(
    h.h2.class("gp-section-label").children("Sessions"),
    h.div.class("gp-panel-card gp-sessions").children(
      model.tasks.sessions.map((session) =>
        h.div
          .key(session.id)
          .class("gp-list-row")
          .children(
            h.span.class("gp-sha").children(session.id.slice(0, 8)),
            h.span(session.agent),
            h.span
              .class("gp-when")
              .children(
                `${String(session.commits)} commit${session.commits === 1 ? "" : "s"}`,
                session.pulls.length > 0 ? ` · ${String(session.pulls.length)} PR(s)` : "",
                session.openDecisions > 0
                  ? ` · ${String(session.openDecisions)} open question(s)`
                  : "",
                session.tokens > 0 ? ` · ${String(session.tokens)} tokens` : "",
              ),
          ),
      ),
    ),
  );
};

export const view = (model: Model, h: Html.H<AppMessage>) => {
  const { zoom, offset } = model.activityScreen;
  const live = AsyncData.isSuccess(model.activityScreen.commits);
  const days = Activity.daysOf(zoom, live, offset);
  const now = Activity.nowOffset(zoom, live, offset);

  const loading = () => [h.div.class("gp-empty").children("Loading history…")];
  const cards = AsyncData.match(model.activityScreen.commits, {
    onIdle: loading,
    onLoading: loading,
    onRefreshing: loading,
    onSuccess: (commits) => {
      const placed = Activity.placeCommits(commits, zoom, offset);
      return placed.length === 0
        ? [h.div.class("gp-empty").children("No commits in this window.")]
        : placed.map(([commit, at]) => commitCard(h, commit, at));
    },
    onStale: ({ data }) =>
      Activity.placeCommits(data, zoom, offset).map(([commit, at]) => commitCard(h, commit, at)),
    onFailure: () => {
      const drawn = fixtureCards(h, zoom, offset);
      return drawn.length === 0
        ? [h.div.class("gp-empty").children("No events in this window.")]
        : drawn;
    },
  });

  return h.div
    .class("gp-screen")
    .style({ "--gp-cal-cols": String(Activity.SPANS[zoom]) })
    .children(
      h.div.class("gp-activity-head").children(
        h.h1.class("gp-heading").children("Activity"),
        segmented(h, {
          key: "timelineZoom",
          label: "Timeline zoom",
          value: zoom,
          options: ZOOMS,
          pick: (next) => AppMessage.ChangedTimelineZoom({ zoom: next }),
        }),
        h.div.class("gp-range").children(
          h.button
            .attr("type", "button")
            .attr("aria-label", "Earlier")
            .on("click", AppMessage.ClickedTimelineEarlier())
            .children("‹"),
          Activity.rangeOf(zoom, live, offset),
          h.button
            .attr("type", "button")
            .attr("aria-label", "Later")
            .disabled(offset === 0)
            .on("click", AppMessage.ClickedTimelineLater())
            .children("›"),
        ),
      ),

      AsyncData.match(model.activityScreen.commits, {
        onIdle: () => undefined,
        onLoading: () => undefined,
        onRefreshing: () => undefined,
        onSuccess: () => undefined,
        onStale: () => undefined,
        onFailure: (reason) =>
          h.p.class("gp-notice").children(`Showing the design's sample timeline — ${reason}.`),
      }),

      sessions(h, model),

      h.div.class("gp-cal-head").children(
        h.div.class("gp-cal-month").children(Activity.monthOf(zoom, live, offset)),
        days.map((day) =>
          h.div
            .class("gp-cal-day")
            .attr("data-today", day.today ? "" : undefined)
            .children(day.letter, " ", h.strong(String(day.date))),
        ),
      ),

      h.div
        .class("gp-cal-body")
        .children(
          now === null
            ? undefined
            : [
                h.div.class("gp-cal-now").style({ left: now }).attr("aria-hidden", "true"),
                h.div.class("gp-cal-now-dot").style({ left: now }).attr("aria-hidden", "true"),
              ],
          h.div.class("gp-cal-grid").children(cards),
        ),
    );
};
