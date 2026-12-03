/**
 * The addresses, as a parsed value.
 *
 * The one router: a `Route.union` whose parser and printer agree, mounted by
 * `BrowserRouter.layer({ base: PREFIX })` so every template here is relative
 * to `/hub`. `route.ts` holds only the prefix and screen names this is built
 * from, and `route.test.ts` checks the round trip here — the router the
 * application actually runs.
 *
 * The `*` on the Code route is what makes a file path work as one route
 * parameter: `src/server/Api.ts` carries slashes that are structure to the URL
 * and content to the screen, and a `:name` segment would stop at the first.
 * The router decodes each segment, so a file name with a space, `%`, `#` or
 * Unicode survives the address bar, and a malformed escape is a `NotFound`
 * route rather than a throw.
 *
 * `/hub` and `/hub/index.html` are the page itself, so they open the default
 * screen (Code with nothing selected) rather than the not-found one.
 */
import { Schema } from "effect";
import { Route, Router } from "effect/ui";

export const AppRoute = Route.union(
  {
    Activity: Route.make("/activity"),
    /** `/code` alone is the bare screen; `/code/src/server/Api.ts` opens a file. */
    Code: Route.make("/code/*"),
    Tasks: Route.make("/tasks"),
    Detail: Route.make("/detail/:id", { params: { id: Schema.String } }),
    Settings: Route.make("/settings"),
    Search: Route.make("/search"),
    /** An address this application does not have. `*` is what was asked for. */
    NotFound: Route.make("/*"),
  },
  Route.redirect("/", () => ({ _tag: "Code", params: { "*": "" }, search: {} })),
  Route.redirect("/index.html", () => ({ _tag: "Code", params: { "*": "" }, search: {} })),
);
export type AppRoute = typeof AppRoute.Type;

/**
 * The route union with `push` and `replace` on each constructor.
 *
 * `update` issues `AppNavigation.Detail.push({ params: { id } })` and ends it
 * with `Command.asNoop`: the new route comes back through the Router
 * subscription as `ChangedUrl`, so the navigation itself reports nothing.
 */
export const AppNavigation = Router.navigable(AppRoute);

/** The Code screen with nothing open. */
export const bareCode = (): AppRoute => AppRoute.Code({ params: { "*": "" } });

/** The file path the Code route names, `""` for none. */
export const codePath = (route: Extract<AppRoute, { readonly _tag: "Code" }>): string =>
  route.params["*"];

/** Which rail item is current. `detail` is reached from Tasks, so it counts. */
export const railScreen = (route: AppRoute): string =>
  AppRoute.match(route, {
    Activity: () => "activity",
    Code: () => "code",
    Tasks: () => "tasks",
    Detail: () => "tasks",
    Settings: () => "settings",
    Search: () => "search",
    NotFound: () => "",
  });
