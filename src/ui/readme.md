# git+ UI

The web interface for `@chr33s/git`, implementing the Claude Design prototypes
`git-plus.dc.html` (dark) and `git-plus light.dc.html` (light).

## What it is

Five screens, in one shell with a collapsible rail:

| Screen       | Contents                                                                      |
| ------------ | ----------------------------------------------------------------------------- |
| **Activity** | Repository history as a calendar timeline, zoomable and pageable              |
| **Code**     | Explorer, file view, editor, history and branch management                    |
| **Tasks**    | Tasks and Change Requests as one hierarchy                                    |
| **Detail**   | A Task, or a Change Request with refs, diff, commits, checks and merge state  |
| **Search**   | One query over Task titles and — through `/grep` — file contents              |
| **Settings** | Identity, branches, tags, remotes, webhooks, maintenance, policy, danger zone |

Both palettes ship. The rail's toggle pins one and remembers it; with no stored
choice the page follows `prefers-color-scheme`.

Screens are addressable — `/hub/tasks`, `/hub/detail/CR-14`,
`/hub/code/src/server/Api.ts` — so a link survives a refresh. The prefix keeps
the page clear of `/:repo/...`, which is why `hub` is not a repository name
(`src/server/Route.ts`); `route.ts` owns the parsing, and the Worker, the node
host and `dev:ui` each answer a client route with the same page.

## Architecture

The UI is one `effect/ui` component (`App` in `app.ts`), which means one shape
repeated everywhere:

| Piece                         | Where                                         |
| ----------------------------- | --------------------------------------------- |
| Every application fact        | `app.model.ts`, `controls.ts`                 |
| Every application event       | `app.message.ts`                              |
| Every state transition        | `app.update.ts` — pure, and exhaustive        |
| Every one-shot effect         | `app.command*.ts` (`Command.Service`s)        |
| Every ongoing external source | `app.subscription.ts`                         |
| Every element-owned library   | `mount.pierre-*.ts`                           |
| The addresses                 | `route.ts` (strings), `app.route.ts` (parsed) |
| The views                     | `app.view.ts`, `view.*.ts`                    |

What follows from that, and is worth knowing before changing anything here:

- A view is a function of the Model. It cannot fetch, store, or touch the DOM;
  the most it can do about a click is name a Message.
- `update` is pure. Anything that reaches the world outside the Model is a
  Command it returns, and every Command answers with a Message — so a failure
  the reader should see is a failure the Model holds.
- No live handle is in the Model. The API clients, the OPFS repository
  (`repository.ts`) and the Pierre instances all have lifetimes, and a lifetime
  is not a fact.
- The message log is the debugging surface: `effect/ui` records every message
  and mount, and `effect/ui/testing` replays them (`Story`) without a browser.
- Kit controls (dialog, menu, tabs, radio group, switch) are _controlled_: whether
  a dialog is open lives in `model.controls`, so a close request is a message
  `update` may refuse, and there is no child state to fold.

## Stack

- **`effect/ui`** (shipped inside `effect`, `@stability unstable`) for Model,
  Message, update, view, Commands, Subscriptions, Mounts and routing, over
  Effect. `effect/ui/html` renders to the light DOM and hosts the browser
  Router; `effect/ui/testing` drives `update` and the view without a browser.
  It requires `strict` and `exactOptionalPropertyTypes`, which this directory's
  `tsconfig.json` sets.
- **`effect/ui/kit`** for accessible controls. Dialogs and menus are controlled
  by `model.controls`; tabs, the task filter and the activity zoom are controlled
  by their screen's Model. The application owns the styles, the immediate search
  draft and the guarded 200 ms search debounce.
- **[`@pierre/trees`](https://github.com/pierrecomputer/pierre)** for the
  explorer. It is path-first, so the `/files` response feeds it unchanged.
- **[`@pierre/diffs`](https://github.com/pierrecomputer/pierre)** for the file
  view and Change Request diffs, with Shiki highlighting.
- **Vite+** for builds, source transforms and same-origin HMR. `effect/ui` needs
  no Vite plugin; a reload restarts the Model.

## Data

**Code reads and writes the server.** The client in `api.ts` calls the
endpoints declared in `src/server/Api.ts`:

| Screen   | Endpoint                                                                                        | Use                                        |
| -------- | ----------------------------------------------------------------------------------------------- | ------------------------------------------ |
| Rail     | `GET /:repo/whoami`                                                                             | Identity, resolved once and handed down    |
| Code     | `GET /:repo/refs`                                                                               | Branch list and the tip oid                |
| Code     | `GET /:repo/files`                                                                              | Tree paths for the explorer                |
| Code     | `GET /:repo/file`                                                                               | Blob content for the view, editor, history |
| Code     | `GET /:repo/object/:oid`                                                                        | Author and date, from the raw commit       |
| Code     | `GET /:repo/commits/:oid`                                                                       | The commit bar's history panel             |
| Code     | `GET /:repo/history/:oid`                                                                       | Commits touching the open file             |
| Code     | `POST /:repo/commit`                                                                            | Committing an edit, a new file, a delete   |
| Code     | `POST /:repo/branches/create`                                                                   | New branch, at the current tip             |
| Search   | `POST /:repo/grep`                                                                              | File contents matching the query           |
| Activity | `GET /:repo/commits/:oid`                                                                       | The timeline, one card per commit          |
| Detail   | `POST /:repo/diff`                                                                              | Which files a Change Request touches       |
| Detail   | `POST /:repo/merge`                                                                             | Merging a _fixture_ Change Request         |
| Detail   | `POST /:repo/hub/pulls/:id/merge`                                                               | Settling a hub Change Request atomically   |
| Settings | `GET /:repo/branches`, `DELETE /:repo/branches/:name`, `POST /:repo/reset`                      | Branch administration                      |
| Settings | `GET/POST /:repo/tags`, `DELETE /:repo/tags/:name`                                              | Tags                                       |
| Settings | `GET/POST /:repo/remotes`, `DELETE /:repo/remotes/:name`, `POST /:repo/fetch`, `/push`, `/pull` | Remotes and sync                           |
| Settings | `GET/POST /:repo/webhooks`, `DELETE /:repo/webhooks/:id`                                        | Webhooks                                   |
| Settings | `POST /:repo/fsck`, `POST /:repo/gc`, `GET /:repo/reflog`                                       | Maintenance                                |

What the API does **not** answer, the UI does not pretend to: the merge-policy
toggles say they are local to the browser, and the danger zone's buttons are
disabled with a title saying why. Offline, every write affordance disables
rather than failing on click.

Editing is the pencil on the file card and the explorer's "+": both attach
`@pierre/diffs`'s editor to the rendered blob, and committing sends the file
with `expected` pinned to the tip the editor opened at — a commit that lands
mid-edit answers `RefConflict` and is shown as one, never silently overwritten.
Offline, the editor disables: the sample repository is read-only because there
is nothing to write to.

**Tasks and Change Requests read the hub.** The git-native hub
(`src/hub/PullRequest.ts`, `src/hub/Projection.ts`, `src/hub/Task.ts`) models
pull requests, reviews, checks and tasks as signed events in `refs/hub/*`, and
`Api.ts` now projects them over HTTP: `GET /hub/tasks`, `GET /hub/pulls`,
`GET /hub/pulls/:id`, and one write — `POST /hub/events`, which appends a
_pre-signed_ event (the server holds nobody's key, so authorship stays where
the key lives). `hub.ts` queries those endpoints through the derived atom
client and answers with the Messages that fold them into the Model; while the
hub holds anything, the screens show the repository's own state. A repository whose hub is empty,
absent or unreachable keeps the design's fixtures (`fixtures.ts`) — the
documented sample, never passed off as live.

**The whole review loop runs in the page.** A branch edited and committed in
OPFS is proposed from the Code screen's **Propose** dialog: the branch is
pushed, a `pr.opened` event is signed and appended, and the new Change
Request opens in Detail — where **Approve** / **Request changes** submit
reviews of the exact revision and threads resolve and take replies. Whether
**Merge** is offered is the _server's_ judgment (`mergeable` on the pull
answers, computed under the published rules), and the merge itself is one
transition: `POST /hub/pulls/:id/merge` fast-forwards the base to the exact
approved head and appends the browser's signed `pr.merged` beside it, judged
together — a refused or offline merge leaves the Change Request open with
the reason, and "Merged" appears only after the projection is re-read. Hub
tasks carry their lease: claim, release, complete or abandon from the detail
screen (task _comments_ are disabled with the reason: no task-comment event
exists in the protocol yet, and task ids must never reach the pull-request
namespace). The Activity screen lists the hub's **sessions**, and the
commits panel picks up cherry-pick, bisect marks, and a rebase entry in the
branch menu (all local in local mode, over the JSON API otherwise).
Settings shows grant expiry, trust freshness and the usage budget beside the
identity, badges remotes with their stored key and standing sync
instruction, and the **Branch policy** card reads `GET /policy` and
publishes edits back through `policy.write`'s own door.

**The browser holds a signing key.** `identity.ts` generates an Ed25519 key
on first use (WebCrypto, through the same `SshSignature` module every other
author uses) and keeps it in OPFS as **one versioned record** — seed and
public line together, the public point re-derived from the seed on every
load and repaired _from the seed_ with a visible note if the two ever
disagree, so the browser can never sign with one key while advertising
another. It signs hub events: creating a Task opens a real `task.opened`
event over `POST /hub/events`, commenting on a hub Change Request appends
`comment.created`, and both are read back from the server's projection —
never shown optimistically. When the server answers a 401, its challenge
carries the nonce _and the RepoID_ — which is what lets a key bootstrap on a
**private** repository, where the unauthenticated `/whoami` that used to
supply the identity is itself refused — and the request retries once under a
signed `auth.request` envelope, the same native scheme the CLI presents.
Every request answers the challenge the same way: the JSON verbs in
`api.ts`, the derived client's hub reads and writes, and smart HTTP itself —
clone, fetch and push hand their challenges to the browser key
(`src/client/Authorize.ts`), a push's envelope binding the exact ref
commands it was signed for. A fresh key is nobody: the Settings identity
card shows its public half so an operator can `hub grant` it, and until a
repository accepts the key (or is served `--open`), mutations report the
refusal. An authentication refusal is never dressed up as the offline
sample: a private repository that turns the key away empties the screens and
says what to grant.

When the API cannot be reached, Code and Diff fall back to the design's sample
repository and **say so** in an inline note, rather than passing fixtures off as
live data. That keeps the UI reviewable without a running Worker.

**Code goes local when the browser allows it.** After first paint the shell
opens the repository in OPFS (`local.ts`): on first load it clones over smart
HTTP with `src/client/Fetch.ts`, and from then on the Code screen's reads and
commits run against the same `Repository` service the server uses — over
`src/adapters/Opfs.ts` — with the server demoted to a remote named `origin`.
The header grows a sync control: **Push ↑n** sends the branch with
`src/client/Push.ts`, **Fetch ↓n** brings origin's movement in (one
advertisement, one pack, both refspecs), and nothing moves without being
asked. The `refs/remotes/origin/*` tracking refs are _observations_ of
origin — written at clone, after a successful push, and by a fetch, never
copied from local heads — so an unpushed commit is still ↑1 after a full
reload, and Push stays enabled over exactly the work that needs it. A
browser without OPFS (or with origin unreachable on first load) simply keeps
the HTTP client; nothing about the page changes.

**The client is derived, not written.** `client.ts` derives an atom-backed
client from `src/server/Api.ts`'s own `HttpApi` declaration
(`AtomHttpApi.Service` from `effect/reactivity`), so paths, payloads
and error unions cannot drift from the server — the compiler owns that now.
It loads lazily (like Shiki) so the entry bundle does not carry the Effect
runtime; `atoms.ts` holds the one `AtomRegistry` the page reads through, and
nothing subscribes to it from a view — Commands read it and turn what it
answers into Messages. The hand-written `api.ts` remains for the screens that
predate the derivation and migrates piecemeal.

### Pointing it at a repository

`index.html` carries two meta tags:

```html
<meta name="gp-repo" content="core" /> <meta name="gp-api-base" content="" />
```

An empty base means same-origin, which is the deployed case — the Worker serves
both this page and `/:repo/…`.

## Working on it

One command, and it starts the API too:

```bash
GIT_ROOT=/path/to/repos npm run dev:ui   # page, bundle and API on :8000
```

`GIT_ROOT` defaults to the working directory. The page asks for the repository
its `index.html` names — `core` unless you change it — so a root without that
one answers 404 and every screen falls back to the design's fixtures, each
notice naming the reason. That is a working UI showing sample data, not a
broken one, and the startup banner prints the root so the mismatch is visible.

```bash
npm run dev:ui              # Vite HMR and API on :8000 — the one to reach for
npm run build:ui            # production bundle to dist/ui
npm run build:ui:debug      # readable, sourcemapped development bundle
npm run watch:ui            # rebuild dist/ui for an external static server
npm run verify:ui           # build, then drive it in a browser
```

`dev:ui` stays in the foreground because Vite is watching. Its middleware and
HMR websocket mount directly on the node host, so the page, source modules and
`/:repo/...` answer on one port without a proxy. `watch:ui` instead writes a
production-shaped bundle for a separate static server.

`dev:ui` and deployment intentionally have different asset sources but the
same route boundary: Vite serves source modules during development, while
`serve --ui` and the Worker serve `dist/ui` after a finished build:

```bash
npm run build:ui && git+ serve --ui
```

Deployed, it is the same shape again: the Worker serves both the page and the
API, and `gp-api-base` stays empty.

`serve --ui` discovers the current repository, including from subdirectories and
bare repositories, and supplies its `/repo` API route to the page at runtime.
Explicit `--root` or `GIT_ROOT` keeps multi-repository hosting. `build:sea` builds
and embeds the UI, generated chunks, and Fontsource Instrument Sans / JetBrains
Mono fonts. The executable serves these directly; `--ui-dir` selects a disk
build instead. Fonts require no external requests.

`verify.ts` runs four suites in Chromium: every screen mounts in both palettes
with nothing thrown; the behaviours from the design conversation still work
(nav collapse, tab switching, hierarchy navigation, theme toggle, deep links,
the kind filter, task creation, commenting, merging, ⌘K search, and the
disabled states of what has no endpoint); and the live surface really does
read and write the API — editing, branch creation, history, grep and the whole
Settings administration surface — the third suite serves the shapes
from `src/server/Api.ts`, so it fails loudly if this UI and that declaration
drift apart. The fourth drives the whole local loop against a _real_ node
host: the page clones into OPFS over smart HTTP, commits locally, pushes back
to origin, and adopts a hub task served by `GET /hub/tasks` — the deployed
shape, end to end.

## Files

The application, in the order the Architecture table above puts it:

| File                      | Role                                              |
| ------------------------- | ------------------------------------------------- |
| `main.ts`                 | Entry point                                       |
| `app.ts`                  | The root component: `init`, wiring, mounting      |
| `app.commands.ts`         | Every Command Layer, and the services it names    |
| `async-data.ts`           | A request's lifecycle as a Model value            |
| `app.model.ts`            | Every application fact, as a schema               |
| `app.message.ts`          | Every application event                           |
| `app.update.ts`           | Every state transition — pure, and exhaustive     |
| `app.command.ts`          | Shared one-shot effects: tasks, grep, history     |
| `app.command.code.ts`     | The Code screen's effects                         |
| `app.command.detail.ts`   | The Change Request workflows                      |
| `app.command.settings.ts` | The Settings administration surface               |
| `app.command.shell.ts`    | Palette, rail, focus, the clipboard               |
| `app.subscription.ts`     | Ongoing external sources: ⌘K, system palette      |
| `app.route.ts`            | The routes: one `Route.union`, parsed and printed |
| `route.ts`                | The addresses, as strings — shared with the host  |
| `app.view.ts`             | The shell's view, and the screen switch           |
| `view.shell.ts`           | The left rail                                     |
| `view.*.ts`               | One module per screen                             |
| `mount.pierre-*.ts`       | The `@pierre/diffs` and `@pierre/trees` mounts    |
| `controls.ts`             | dialog and menu open state, controlled by kit     |
| `view.controls.ts`        | the kit dialog and segmented control, styled      |
| `icon.ts`                 | Phosphor Icons (regular), as `effect/ui` nodes    |

What the screens read, and what they read it with:

| File            | Role                                       |
| --------------- | ------------------------------------------ |
| `api.ts`        | Typed client for the JSON API              |
| `client.ts`     | Atom client derived from `Api.ts`          |
| `atoms.ts`      | The page's one `AtomRegistry`              |
| `repository.ts` | Which client answers, and who holds it     |
| `local.ts`      | OPFS repository; clone, commit, push       |
| `hub.ts`        | Hub queries, answered as Messages          |
| `identity.ts`   | The browser's signing key; hub writes      |
| `thrown.ts`     | What a rejected promise carries, unwrapped |
| `highlight.ts`  | Lazy `@pierre/diffs` loader                |

The domain each screen is about:

| File          | Role                                            |
| ------------- | ----------------------------------------------- |
| `model.ts`    | Task / Change Request domain                    |
| `task.ts`     | Tasks as a tree: read, replace, re-file         |
| `code.ts`     | The Code screen's view, and the design's sample |
| `activity.ts` | The timeline's windows and rows                 |
| `settings.ts` | The Settings cards, as data                     |
| `fixtures.ts` | The design's Task data                          |
| `theme.ts`    | Palette choice and persistence                  |
| `time.ts`     | Relative times, in the design's words           |

And the surrounding build:

| File                   | Role                                          |
| ---------------------- | --------------------------------------------- |
| `tokens.css`           | Both palettes, as custom properties           |
| `styles/*.css`         | Shell, primitives, and screen styles          |
| `dev.ts`               | Vite middleware mounted on the node host      |
| `../../vite.config.ts` | Vite+ build, lint and formatter configuration |
| `verify.ts`            | Browser checks                                |

## Notes for whoever picks this up

- **`@pierre/diffs@1.3.5` cannot be imported the normal way.** Its
  `sideEffects` names `dist/components/web-components.js` — the module that
  registers `<diffs-container>` — but no `exports` subpath reaches it.
  `vite.config.ts` aliases the specifier to the file, and `globals.d.ts`
  declares it. Both can go once the package exports it.

- **The UI is its own TypeScript project.** `src/ui/tsconfig.json` sets
  `lib: ["ES2024", "DOM", "DOM.Iterable"]`; the root project keeps `WebWorker`
  for `src/`. Both in one program mis-resolves DOM members — it made
  `input.after(button)` typecheck against a `Response`-shaped overload, and
  `lib.dom.d.ts` itself reports duplicate index signatures — so `npm run check`
  runs `tsc` once per project.

- **Kit controls are controlled.** `effect/ui/kit` owns focus, ARIA, keyboard
  and dismissal, and asks for changes through events (`RequestedCloseDialog`,
  `PickedMenuItem`, ...); the Model decides. Its DOM (ids, `data-*`) is the
  kit's, so `verify.ts` and the CSS select by this application's classes and by
  role, not by framework ids. The old modal Tab-trap patch is gone; the verifier
  still checks Tab containment and trigger focus return.

- **Routing is the Router's.** `BrowserRouter.layer({ routes, base: "/hub" })`
  intercepts anchors the routes parse and reports every address change as
  `ChangedUrl`; `update` navigates with `Router.push(...)` Commands. The legacy
  `#/screen/id` rewrite lives in `public/bootstrap.js` for cold loads only: an
  old hash link clicked inside an already-open page is no longer rewritten.

- **No interrupt keys.** Commands are not cancelled by a newer one, so every
  answer names its subject (query, ref, task id) and `update` drops stale ones.

- **Shiki is loaded on demand.** It carries every bundled grammar, which is
  megabytes. `highlight.ts` defers `@pierre/diffs` to first use so Activity,
  Tasks and Settings never pay for it; the runtime-validated entry bundle is
  ~545 kB (~163 kB gzipped) and grammars arrive per language.
