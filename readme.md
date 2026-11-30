# @chr33s/git

> **Universal AI-native Git smart-HTTP server, browser client & Unix CLI**  
> Built on Effect v4 with modern TypeScript and Web APIs.

Git+ makes the repository the system of record for source, collaboration, agent work, reusable knowledge, and invocation audit. The same Git core runs in a Cloudflare Durable Object, a Node.js process, a browser tab, or a terminal. Standard Git clients still clone and push over Smart-HTTP.

---

## What Git+ adds

Git+ puts three planes beside ordinary Git history:

```text
WORK
  tasks / pull requests / sessions / decisions

KNOWLEDGE
  OKF-compatible repository knowledge
  bounded Repository Memory

AUDIT
  agent Invocations
  exact repository context
  runtime telemetry
```

They share the same Git object store, repository identity, signed membership, and capability model.

- Identity, collaboration, sessions, audit records, and knowledge replicate with the repository. A hosting provider database is not the source of truth.
- Signed sessions record what an agent was asked, which decisions it requested, and which repository state it produced.
- Context Packs bind selected blobs and gitlinks to one exact Git tree. ContextRender commits to the ordered semantic segments that crossed the invocation boundary.
- OpenTelemetry GenAI signals are normalized into signed `refs/hub/trace/*` audit records. High-cardinality telemetry stays out of protected-branch policy folds.
- `.gitplus/knowledge/` is an OKF-compatible Markdown corpus with optional Git+ signed citations and structured Git evidence. Repository Memory is a small, regenerable session-start projection.
- Retrieved content, knowledge, OTel attributes, and editorial verification remain data unless repository policy grants them authority.

Automatic forwarding and webhooks are best effort: outages and restarts can lose
deliveries. They do not replace backups. See the
[delivery contract and reconciliation procedure](docs/operations.md#background-delivery-and-reconciliation).

### Documentation map

Choose the document for the job rather than reading the design set front to back:

| If you want to…                                                              | Start here                                               |
| ---------------------------------------------------------------------------- | -------------------------------------------------------- |
| install, run, or discover CLI commands                                       | [`docs/cli.md`](docs/cli.md) and `git+ <command> --help` |
| install binaries, protect credential files, or recover damaged metadata      | [`docs/operations.md`](docs/operations.md)               |
| understand repository identity, membership, PRs, reviews, checks, or policy  | [`docs/hub.md`](docs/hub.md)                             |
| grant agents access or record agent sessions, tasks, and wake rules          | [`docs/agents.md`](docs/agents.md)                       |
| operate or reason about the merge queue                                      | [`docs/queue.md`](docs/queue.md)                         |
| record and audit code-anchored constraints, or read them before editing      | [`docs/notes.md`](docs/notes.md)                         |
| configure validated agent recall, maintenance, and draft knowledge proposals | [`docs/proactive-memory.md`](docs/proactive-memory.md)   |
| understand social identity, introductions, federation, and discovery         | [`docs/web-of-trust.md`](docs/web-of-trust.md)           |
| change the implementation or add a backend/surface                           | [`docs/internals.md`](docs/internals.md)                 |

---

## Library

The npm package `@chr33s/git` is the Git wire protocol only: SHA-1, object and
pack codecs, pkt-line framing, the storage ports, typed errors, and a
receive-pack client that needs no repository. The library is portable (no `node:*`), side-effect free, and depends only on
`effect`, as a peer.

```bash
npm install @chr33s/git effect
```

```ts
import { Effect } from "effect";
import { Format } from "@chr33s/git";
import { pushObjects } from "@chr33s/git/Wire";

const push = Effect.gen(function* () {
  // blob, tree and commit built with Format.encodeTree / Format.encodeCommit
  const oid = yield* Format.hashObject(commit);
  // `objects` is everything the remote lacks; nothing is walked.
  return yield* pushObjects({
    url,
    token,
    ref: "refs/heads/main",
    oid,
    objects: [blob, tree, commit],
  });
});
```

Every namespace is also its own entry point (`@chr33s/git/Pkt`,
`@chr33s/git/Pack`, …). `npm publish` builds `dist/lib` and `dist/bin` first (`prepack`).

The package also installs the `git+` and `git-remote-git+id` bins: the CLI
bundled with its dependencies into `dist/bin` (`npm run build:bin`), run by your
node (>= 24.12), with the built UI in `dist/ui` for `serve --ui`.

## Quick start

`npm i -g @chr33s/git` installs the CLI. To develop, install [mise](https://mise.jdx.dev/) and use
the checkout, or a [standalone binary](docs/operations.md#standalone-cli-installation). Node 26 is the
blessed development and binary-build version; the source compatibility floor is
Node 24.12.0.

```bash
git clone https://github.com/chr33s/git.git
cd git
mise install
npm ci                 # installation does not rewrite the checkout
```

### Run a server

```bash
GIT_ROOT=./repos git+ serve --port=8080
```

Standard Git clients work against Smart-HTTP:

```bash
git clone http://127.0.0.1:8080/my-repo.git
```

For a local scratch repository that intentionally allows unguarded writes:

```bash
GIT_ROOT=./repos git+ serve --port=8080 --open
```

---

## Work

Git+ stores collaboration as signed Git-native records. Common command families are:

```text
hub / id / credential
pr / task / queue
session / wake
```

A harness opens a session, the agent produces ordinary Git commits, and the harness records the durable result:

```bash
session=$(git+ session open \
  --key="$HOME/.ssh/id_ed25519" \
  --agent=claude-code \
  --model=model-x \
  --prompt="Fix authentication policy")

# edit / test / commit

git+ session produce \
  --key="$HOME/.ssh/id_ed25519" \
  --session="$session" \
  --commit=HEAD \
  --note="Worker auth tests require the production policy fixture"
```

Inspect the work by session or by the branch it produced:

```bash
git+ session show "$session"
git+ session show --branch=feature/auth
```

When a decision needs human judgement, `git+ session ask` / `answer` records that decision as signed causal provenance so it does not disappear into chat.

See [`docs/agents.md`](docs/agents.md) for the collaboration and session model.

---

## Knowledge

Repository knowledge is ordinary versioned content under `.gitplus/knowledge/`:

```text
.gitplus/knowledge/
  index.md
  architecture/
  conventions/
  gotchas/
  playbooks/
  decisions/
```

The directory is directly **Open Knowledge Format (OKF)** compatible Markdown/YAML. Clone or copy it and it remains portable; there is no Git+-specific import/export translation layer.

Git+ adds stronger repository provenance under a namespaced `gitplus:` frontmatter extension:

```text
signed record citations
blob/gitlink evidence dependencies
external content digests/snapshots
signed verification records
```

Edit and browse the corpus with normal Git and filesystem tools:

```bash
$EDITOR .gitplus/knowledge/gotchas/worker-auth.md
git diff .gitplus/knowledge
git log -- .gitplus/knowledge/gotchas/worker-auth.md
```

Git+ adds the check ordinary file tools cannot perform:

```bash
# Check the whole corpus
git+ knowledge check

# Check one Concept
git+ knowledge check gotchas/worker-auth
```

The check reports repository, temporal (`stale_after`), and external-source freshness separately. Changed evidence means **revalidate**; it does not mean **false**.

Repository Memory is the small projection suitable for every session start:

```bash
git+ session memory
git+ session memory --distill
```

Knowledge and Memory are data, not instruction authority.

See [`docs/knowledge.md`](docs/knowledge.md).

---

## Audit

Users inspect an **Invocation**. Git+ keeps the pre-call Context Exposure and post-call runtime record separate internally, then joins them for the CLI and UI:

```text
Invocation
  Context
    exact tree
    selected blobs/gitlinks
    ContextRender verification

  Runtime
    provider / requested + response model
    usage / finish / error
    attempts when explicitly observed

  Operations
    tools / workspace / context lifecycle

  Capture
    OTel correlation / coverage / known loss
```

### Audit a session

```bash
git+ session show "$session" --audit
git+ session show --branch=feature/auth --audit
```

Harness-native OpenTelemetry GenAI is the preferred runtime input. OTel IDs are correlation metadata; signed Git record OIDs are durable audit identity. Known sampling, transformation, or exporter loss weakens the coverage claim instead of being hidden.

### Inspect repository context

```bash
# Build context for a task
git+ context for --task="fix authentication policy"

# Explain why evidence was selected
git+ context why <pack> src/auth.ts

# Verify one historical invocation/exposure
git+ context audit <invocation-or-exposure>
```

Context Packs distinguish ordinary blobs from mode-160000 gitlinks and resolve both against one exact Repository View. A durable Context Exposure retains `view.tree` through a real Git tree edge, not only an OID written in JSON.

ContextRender uses one exact V1 binary framing. The digest binds segment order, logical placement, media type, and exact body bytes.

See [`docs/context-pack.md`](docs/context-pack.md) and [`docs/telemetry.md`](docs/telemetry.md).

---

## CLI

The executable is the syntax reference:

```bash
git+ --help
git+ session --help
git+ context --help
```

The CLI uses the same repository engine as the server. Repo-scoped commands default to the current checkout. Human-facing arguments accept normal Git revisions and unambiguous abbreviated OIDs; canonical stored records use qualified Git OIDs.

[`docs/cli.md`](docs/cli.md) explains workflow conventions. Its top-level command snapshot is generated from the executable with `npm run docs:cli`, so the docs do not maintain a second flag schema by hand.

---

## Web interface

The UI in `src/ui/` covers repository browsing, commits, tasks, pull requests, sessions, knowledge state, and the agent Flight Recorder.

The Flight Recorder groups audit history by session and Invocation, so users do not have to reconstruct Context Exposure and telemetry records themselves. Concurrent trace branches stay visible as causal lanes instead of being flattened by timestamp.

```bash
# Claim a pending task from the hub DAG on a 15-minute lease
git+ task claim my-repo task-102 --key="$HOME/.ssh/id_ed25519" --ttl=900

# Record how the task was resolved, which also ends the claim
git+ task close my-repo task-102 --key="$HOME/.ssh/id_ed25519" --outcome=completed
```

---

## Web Interface

The web interface in `src/ui/` provides a lightweight file browser, commit viewer, task manager, and pull request inspector, built as one [Foldkit](https://github.com/foldkit/foldkit) application over Effect.

```bash
# Development mode: watch UI and bind embedded API server on :8000
GIT_ROOT=./repos npm run dev:ui

# Serve the current repository (also discovers it from subdirectories)
npm run build:ui
git+ serve --ui

# Host a directory of repositories explicitly
git+ serve --root ./repos --ui
```

For development:

```bash
GIT_ROOT=./repos npm run dev:ui
```

---

## Development

```bash
# Install workspace dependencies without changing source files
npm ci

# Read-only formatting, lint and type checks
npm run check

# Fast feedback loop
npm run test:unit

# Integration suite only (workerd)
npm run test:integration

# Pinned stock-Git and SEA compatibility suite
npm run build:sea
npm run test:interop

# Everything
npm test

# Build the preferred end-user executable (Node 26+)
npm run build:sea
./dist/sea/git+ --help
# From any repository, using just the executable:
/path/to/git+ serve --ui
```

The build also emits `dist/sea/git-remote-git+id`, a symlink to the executable on
Unix. Install both names to support `git+id://` remotes; the binary dispatches
the helper protocol from its invoked name. See [installation](docs/operations.md#standalone-cli-installation).

The SEA embeds the production UI and Fontsource fonts; it needs no adjacent
`dist/ui`, Node installation, or npm packages. `serve --ui` uses the current
repository at `/repo` and injects that selection into the page. `--ui-dir`
overrides the embedded UI. Explicit `--root` or `GIT_ROOT` retains multi-repository
hosting; that mode uses the repository named by the UI page.

`npm run check` intentionally includes the repository's Effect and anti-slop
rules as correctness checks, not automatic style fixes. `npm run fix` is the
explicit opt-in formatter/linter repair command. Run `npm run setup` only to
regenerate build metadata and Wrangler binding types (for example, after
changing `package.json` or `wrangler.test.json`); it is never part of
installation or checking.

After changing the command surface, regenerate the CLI help snapshot:

```bash
npm run docs:cli
```

Documentation map: [`docs/readme.md`](docs/readme.md).

For vulnerability reports, use the private channel in [the security policy](security.md).
