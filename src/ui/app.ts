/**
 * The application, assembled.
 *
 * One root component: this owns the document. The route is part of the Model —
 * the browser Router turns `popstate`, an intercepted link click and a
 * navigation Command of our own into one `ChangedUrl` message, so there is
 * exactly one path from an address to a screen.
 *
 * `init` reads the world once — the address, the stored palette, the stored
 * rail width — and everything after that arrives as a Message. The two things
 * it starts are the two the page cannot draw itself: who is asking, and what
 * the repository's hub holds.
 *
 * `update` stays the pure `(model, message) => { model, commands }` of
 * `app.update.ts`; the component's `$` turns that into a step here, so the
 * transitions are readable and testable without the runtime.
 */
import { Layer, Option, Schema } from "effect";
import { Component, Head, Router } from "effect/ui";
import { BrowserHost, BrowserRouter, Html } from "effect/ui/html";

import * as AsyncData from "./async-data.ts";
import * as Controls from "./controls.ts";
import { AppMessage } from "./app.message.ts";
import { Model } from "./app.model.ts";
import { AppRoute, codePath } from "./app.route.ts";
import { layer } from "./app.commands.ts";
import { update, type Return } from "./app.update.ts";
import { view } from "./app.view.ts";
import { subscriptions } from "./app.subscription.ts";
import { FetchIdentity, LoadCommits, LoadTasks, seedSessions, seedTasks } from "./app.command.ts";
import { LoadBrowserKey, LoadSettings } from "./app.command.settings.ts";
import { LoadCode, OpenLocalRepository } from "./app.command.code.ts";
import { HydrateDetail } from "./app.command.detail.ts";
import { railCollapsed } from "./app.command.shell.ts";
import { PREFIX } from "./route.ts";
import { repoFromDocument } from "./client.ts";
import { clientFromDocument } from "./api.ts";
import * as palette from "./theme.ts";

const initial = (route: AppRoute): Return => {
  return {
    model: {
      controls: Controls.init(),
      route,
      repo: repoFromDocument(),
      cloneUrl: clientFromDocument().cloneUrl,
      theme: palette.current(),
      themePinned: palette.stored() !== null,
      viewer: AsyncData.Loading(),
      localRepository: "Unavailable",
      query: "",
      // A cold load on a malformed address explains itself too, not only one
      // reached by a link: the address bar is the one place a reader types.
      navError:
        route._tag === "NotFound" ? Option.some("this link's address is malformed") : Option.none(),
      railCollapsed: railCollapsed(),
      tasks: {
        // The design's sample data, which is what an offline page shows. The
        // hub replaces it wholesale when it answers with anything.
        tasks: seedTasks,
        sessions: seedSessions,
        liveNotice: null,
        load: AsyncData.Loading(),
      },
      tasksScreen: { filter: "all", title: "", desc: "", parent: "", submitting: false },
      searchScreen: { code: AsyncData.Idle() },
      activityScreen: { zoom: "week", offset: 0, commits: AsyncData.Loading(), wanted: 0 },
      detailScreen: {
        tab: "conversation",
        // Seeded from the address: a cold load on a Change Request is opening
        // it, exactly as a click would be, and a diff that did not know whose
        // it was would wait for an answer it had already been given.
        diffFor: route._tag === "Detail" ? route.params.id : null,
        diff: AsyncData.Idle(),
        comment: "",
        replies: {},
        acting: false,
        notice: null,
        taskNotice: null,
        moveNotice: null,
      },
      codeScreen: {
        view: AsyncData.Loading(),
        wantedRef: "",
        mode: "view",
        newPath: null,
        draft: "",
        message: "",
        saving: false,
        editError: null,
        panel: "none",
        history: AsyncData.Idle(),
        at: null,
        session: 0,
        diffing: false,
        unreadable: false,
        copied: false,
        sync: null,
        syncing: false,
        syncNotice: null,
        newBranch: "",
        proposeTitle: "",
        proposeDescription: "",
        bisect: null,
      },
      settingsScreen: {
        data: AsyncData.Loading(),
        browserKey: null,
        notes: {},
        busy: false,
        policyPublished: null,
        reflog: null,
        forms: {
          resetRef: "",
          resetTo: "",
          tagName: "",
          tagMessage: "",
          remoteName: "",
          remoteUrl: "",
          remoteCredential: "",
          webhookUrl: "",
          webhookSecret: "",
          policyProtected: "",
          policyApprovals: "0",
          policyChecks: "",
          policyRequirePullRequest: false,
          policyRequireResolvedThreads: false,
        },
      },
    },
    commands: [
      FetchIdentity.make(),
      LoadTasks.make(),
      LoadCommits.make({ wanted: 0 }),
      LoadSettings.make(),
      LoadBrowserKey.make(),
      // The address may already name a file; opening it is what makes a deep
      // link land on that file rather than on the README.
      LoadCode.make({ ref: "", keep: route._tag === "Code" ? codePath(route) : "" }),
      // Off the boot path: the clone brings the pack machinery and the Effect
      // runtime with it, and first paint should not wait on either.
      OpenLocalRepository.make({ subject: null }),
      // A cold load on a Change Request fills in what a listing row omits,
      // exactly as opening one from the list does.
      ...(route._tag === "Detail" ? [HydrateDetail.make({ id: route.params.id, head: null })] : []),
    ],
  };
};

export const App = Html.component({
  name: "App",
  // The first route arrives through props and every later change as a
  // message, which puts navigation in the message log.
  props: Schema.Struct({ route: AppRoute }),
  model: Model,
  message: AppMessage,
})
  .make({
    init: ($) => {
      const first = initial($.props.route);
      return $.set(first.model).run(...(first.commands ?? []));
    },
    update: ($, message) => {
      const next = update($.model, message);
      return $.set(next.model).run(...(next.commands ?? []));
    },
    subscriptions: ({ model }) => [
      ...subscriptions(model),
      Router.subscription(AppRoute, model.route, (route) => AppMessage.ChangedUrl({ route })),
    ],
    head: () => [Head.title("git+")],
    view: (h, model) => view(model, h),
  })
  .pipe(Component.provide(layer));

/** Mount the application into the page's container. */
export const main = (container: Element) =>
  BrowserHost.mount(App, Router.props(AppRoute), container).pipe(
    Layer.provide(BrowserRouter.layer({ routes: AppRoute, base: PREFIX })),
    Layer.launch,
  );
