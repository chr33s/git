/**
 * The left rail, and the frame the screens render inside.
 *
 * Two behaviours the design conversation settled on: clicking the git+ logo
 * collapses the rail to a 64px strip of 36px icon squares and back, and the
 * search row carries a ⌘K hint that collapses to a bare icon button with it.
 * The hint is honoured — ⌘K (or Ctrl+K) focuses the search input, expanding
 * the rail first if it was collapsed — but the keystroke is a Subscription and
 * the focus is a Command, because neither belongs to a view.
 *
 * The repo header (breadcrumb, Public, branch, Clone) belongs to Code alone.
 * The design review was explicit: Activity, Tasks, detail and Settings start
 * with their own heading, so Code renders that header itself rather than the
 * shell rendering it for everyone.
 */
import type { View } from "effect/ui";
import type { Html } from "effect/ui/html";

import * as icon from "./icon.ts";
import { initials } from "./time.ts";
import { AppMessage } from "./app.message.ts";
import { AppRoute, railScreen } from "./app.route.ts";
import { type Model, subjectOf } from "./app.model.ts";
import * as Tasks from "./task.ts";

/** The rail's search input, for the Command that ⌘K sends focus through. */
export const SEARCH_INPUT = ".gp-search input";

/**
 * A rail entry: a real anchor, so open-in-new-tab and the status bar work and
 * the Router takes the plain click.
 */
const item = (
  h: Html.H<AppMessage>,
  model: Model,
  href: string,
  route: AppRoute,
  label: string,
  glyph: View.Input<AppMessage>,
  badge?: number,
) =>
  h.a
    .class("gp-nav-item")
    .attr("href", href)
    .attr("aria-current", railScreen(model.route) === railScreen(route) ? "page" : "false")
    .attr("title", model.railCollapsed ? label : "")
    .children(
      glyph,
      h.span.class("gp-nav-label").children(label),
      badge === undefined ? undefined : h.span.class("gp-nav-badge").children(String(badge)),
    );

export const sidebar = (model: Model, h: Html.H<AppMessage>) =>
  h.nav
    .class("gp-sidebar")
    .attr("data-collapsed", model.railCollapsed ? "" : undefined)
    .attr("aria-label", "Primary")
    .children(
      h.button
        .class("gp-logo-row")
        .attr("type", "button")
        .attr("title", "Toggle navigation")
        .attr("aria-expanded", model.railCollapsed ? "false" : "true")
        .on("click", AppMessage.ClickedRailToggle())
        .children(
          h.span.class("gp-logo-mark").children(icon.logo(h)),
          h.span.class("gp-logo-text").children("git", h.span("+")),
        ),

      h.div
        .class("gp-search")
        .attr("data-empty", model.query === "" ? "" : undefined)
        .attr("title", "Search")
        .on("click", AppMessage.ClickedSearchField())
        .children(
          icon.search(h),
          h.span.class("gp-nav-label").children("Search"),
          h.span.class("gp-search-kbd").children("⌘K"),
          h.input
            .id("gp-search-input")
            .class("gp-visually-hidden")
            .attr("type", "search")
            .attr("name", "q")
            .attr("aria-label", "Search")
            .value(model.query)
            .on("input", ({ value }) => AppMessage.ChangedSearchDraft({ query: value }))
            .on(
              "keydown",
              ({ key }) =>
                key === "Escape" ? AppMessage.ChangedSearchQuery({ query: "" }) : undefined,
              { preventDefault: true },
            ),
          model.query === ""
            ? undefined
            : h.button
                .class("gp-search-clear")
                .attr("type", "button")
                .attr("data-search-clear", "")
                .attr("aria-label", "Clear search")
                .on("click", AppMessage.ChangedSearchQuery({ query: "" }))
                .children("×"),
        ),

      h.div
        .class("gp-nav-list")
        .children(
          item(
            h,
            model,
            AppRoute.Activity.href(),
            AppRoute.Activity(),
            "Activity",
            icon.activity(h),
          ),
          item(
            h,
            model,
            AppRoute.Code.href({ params: { "*": "" } }),
            AppRoute.Code({ params: { "*": "" } }),
            "Code",
            icon.code(h),
          ),
          item(
            h,
            model,
            AppRoute.Tasks.href(),
            AppRoute.Tasks(),
            "Tasks",
            icon.tasks(h),
            Tasks.openCount(model.tasks.tasks),
          ),
          item(
            h,
            model,
            AppRoute.Settings.href(),
            AppRoute.Settings(),
            "Settings",
            icon.settings(h),
          ),
        ),

      h.div.class("gp-sidebar-foot").children(
        h.span.class("gp-user-avatar").children(initials(subjectOf(model) ?? "anon")),
        h.span.class("gp-user-name").children(subjectOf(model) ?? "anonymous"),
        h.button
          .class("gp-theme-toggle")
          .attr("type", "button")
          .attr("title", model.theme === "dark" ? "Switch to light" : "Switch to dark")
          .attr(
            "aria-label",
            model.theme === "dark" ? "Switch to light theme" : "Switch to dark theme",
          )
          .on("click", AppMessage.ClickedThemeToggle())
          .children(model.theme === "dark" ? icon.sun(h) : icon.moon(h)),
      ),
    );
