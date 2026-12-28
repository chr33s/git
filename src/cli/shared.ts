/**
 * Helpers every CLI command group leans on.
 *
 * The shared flags, layer wiring and revision resolution live here rather
 * than in `main.ts` because `main.ts` imports the command modules — a helper
 * they need has to sit below both to avoid a cycle.
 */
import * as fs from "node:fs";
import * as path from "node:path";

import { Config, Context, Effect, Layer, Result } from "effect";
import { Argument, Flag } from "effect/cli";

import {
  formatPublicKey,
  parsePrivateKey,
  parsePublicKey,
  type PrivateKey,
  type PublicKey,
} from "../crypto/SshSignature.ts";
import { Invalid } from "../git/Error.ts";
import type { Signature } from "../git/Format.ts";
import { stores } from "../git/Node.ts";
import * as GitRepository from "../git/Repository.ts";
import * as RedactionCache from "../hub/Redaction.node.ts";
import { Repository } from "../git/Repository.ts";
import { MergeState } from "../git/MergeState.ts";
import { IndexStore, WorkTree } from "../git/Work.ts";
import { workspace } from "../git/Work.node.ts";
import * as Egress from "../host/Egress.node.ts";
import * as AfterPush from "../server/AfterPush.node.ts";
import { isOid } from "../git/Store.ts";
import { readGenesis } from "../trust/Genesis.ts";
import { project as projectTrust, type Projection } from "../trust/Projection.ts";
import { GitInvocation } from "./GitCompat.ts";
import { discoverRepository } from "./GitCompat.node.ts";

/**
 * A comma-separated flag value as the list it names.
 *
 * Trimmed and with empties dropped, so `a, b` and `a,,b` and a trailing comma
 * all read as the same two entries — and an empty flag is an empty list rather
 * than a list holding one empty string, which is what `"".split(",")` gives and
 * what every hand-rolled copy of this had to remember to guard.
 */
export const commaList = (value: string): ReadonlyArray<string> =>
  value
    .split(",")
    .map((entry) => entry.trim())
    .filter((entry) => entry !== "");

export const rootFlag = Flag.String("root").pipe(
  Flag.withDefault("."),
  Flag.withDescription("Directory holding one bare repository per subdirectory"),
);

export const repoArgument = Argument.String("repo");

/**
 * Who a CLI commit is by. `git` reads `user.name`/`user.email` from its own
 * config; there is no such file here, so `Config` is the one place a caller
 * can say, and the fallback is honest rather than a fake identity.
 */
export const cliSignature = Effect.fn("cli.signature")(function* () {
  const name = yield* Config.String("GIT_AUTHOR_NAME").pipe(
    Config.orElse(() => Config.String("USER")),
    Config.withDefault("chr33s-git"),
  );
  const email = yield* Config.String("GIT_AUTHOR_EMAIL").pipe(
    Config.withDefault("chr33s-git@localhost"),
  );
  return {
    name,
    email,
    at: new Date(),
    offset: -new Date().getTimezoneOffset(),
  } satisfies Signature;
});

/**
 * A revision as a user types it. `git` accepts `main` for
 * `refs/heads/main`, and a CLI that demanded the full name for every
 * argument would be the only thing here that did — so the disambiguation
 * lives at this layer, in git's own order, rather than in the ref store.
 */
export const resolveRev = Effect.fn("cli.resolveRev")(function* (
  repository: Repository["Service"],
  rev: string,
) {
  if (isOid(rev)) return rev;
  for (const candidate of [
    rev,
    `refs/${rev}`,
    `refs/tags/${rev}`,
    `refs/heads/${rev}`,
    `refs/remotes/${rev}`,
    `refs/remotes/${rev}/HEAD`,
  ]) {
    const found = yield* repository.resolve(candidate);
    if (found !== null) return found;
  }
  return null;
});

/** The full ref name a branch argument means, for commands that write one. */
export const refNameOf = (rev: string) => (rev.startsWith("refs/") ? rev : `refs/heads/${rev}`);

/** `resolveRev` where not finding it is the end of the command. */
export const mustResolve = Effect.fn("cli.mustResolve")(function* (
  repository: Repository["Service"],
  rev: string,
) {
  const oid = yield* resolveRev(repository, rev);
  if (oid === null) {
    return yield* new Invalid({ field: "ref", reason: `unknown revision '${rev}'` });
  }
  return oid;
});

export interface RepoOptions {
  /**
   * Whether landing a ref tells whoever the repository says to tell.
   *
   * On by default and safe: the chain is derived from the repository rather
   * than configured here, so a clone with no `webhooks.json` and no
   * `remotes.json` just delivers to nothing. Off is for a caller that holds
   * the configuration and means to move a ref without acting on it.
   *
   * Only `Repository.receive` runs the chain — `setRef`, `commit` and `merge`
   * move a ref and tell nobody — so this reaches exactly the verbs that land
   * through it.
   */
  readonly notify?: boolean;
}

/**
 * The genesis of a repository that has one, or the refusal that says how.
 *
 * One guard, because every verb that touches identity, trust, the hub or the
 * social log has to ask this first and they had each grown their own — four
 * copies telling the same user two different things about the same repository,
 * one naming the command that fixes it and one not. What a caller does with
 * the answer still differs; asking is what does not.
 */
export const mustBeEnabled = Effect.fn("cli.mustBeEnabled")(function* (repo: string) {
  const stored = yield* readGenesis();
  if (stored === null) {
    return yield* new Invalid({
      field: "repo",
      reason: `${repo} has no genesis; run \`git+ hub init ${repo} --key <key>\` first`,
    });
  }
  return stored;
});

/**
 * The repository's identity and membership, where it has them.
 *
 * The tolerant half of `mustBeEnabled`: a repository with no genesis can still
 * check portable source Concepts and select source evidence — that is §18's
 * compatibility promise — and cannot judge signed provenance, which the
 * report says rather than papers over. One definition, because the null
 * policy is the whole content of the difference from `mustBeEnabled`.
 */
export const membershipOrNull = Effect.fn("cli.membershipOrNull")(function* () {
  const stored = yield* readGenesis();
  if (stored === null) return { repo: null, trust: null } as const;
  const trust: Projection = yield* projectTrust(stored.genesis);
  return { repo: stored.genesis.repoId, trust } as const;
});

export const withRepo = <A, E>(
  root: string,
  repo: string,
  effect: Effect.Effect<A, E, Repository | GitRepository.Hooks>,
  options?: RepoOptions,
): Effect.Effect<A, E> => {
  // `provideMerge` for the hooks, so the verb can reach them too. Only a verb
  // that writes a ref outside `receive` — every hub append is an
  // `Event.appendTo`, which is a `setRef` — can say what it wrote, and that is
  // the difference between a mirror that is behind and one that is wrong.
  const under = (hooks: Layer.Layer<GitRepository.Hooks>) =>
    effect.pipe(
      Effect.provide(
        GitRepository.layer.pipe(
          Layer.provideMerge(hooks),
          Layer.provide(stores(path.join(root, repo))),
          // Kept beside the repository, because every verb here is its own
          // process and an in-process answer would never be read a second
          // time. See `hub/Redaction.node.beside` for why it is a file rather
          // than a ref, and docs/telemetry.md §13.1 for what it costs when
          // nothing is kept.
          Layer.provideMerge(RedactionCache.beside(path.join(root, repo))),
        ),
      ),
    );
  if (options?.notify === false) return under(GitRepository.hooksNoop);

  // Started in the hook, awaited here — the whole difference from the
  // server's chain, where a hook's work is detached to outlive the HTTP
  // response. Here the process exits when the verb is done, so a detached
  // fork dies with it, and awaiting *inside* the hook would be worse still:
  // the chain runs between the ref moving and everything the caller does
  // next, so a slow receiver would hold that window open with the ref
  // already swapped.
  const deliveries = AfterPush.deliveries();
  // Held and sent once: what a verb did is one thing that happened. A landing
  // moves the branch through `receive` and then appends the records that say
  // what it holds; announced separately those become separate pushes to every
  // mirror — separately lost, so one can arrive without the other and leave
  // the mirror wrong rather than behind.
  // Enforce host egress policy on outbound webhooks and mirror forwarding
  // triggered by CLI landings (such as `queue run` invoked by wake rules).
  // Keep the egress dispatcher open until `deliveries.settle` finishes.
  let activeEgress: ReturnType<typeof Egress.make> | null = null;
  const cliEgress = Layer.effect(
    GitRepository.Hooks,
    Effect.gen(function* () {
      const origins = yield* Egress.configuration().pipe(
        Effect.orElseSucceed(() => new Set<string>()),
      );
      const allowLoopback = yield* Egress.loopbackConfiguration.pipe(
        Effect.orElseSucceed(() => false),
      );
      activeEgress = Egress.make(origins, { allowLoopback });
      return yield* Layer.build(
        AfterPush.chain({
          root,
          repo,
          background: deliveries.background,
          transport: activeEgress.fetch,
        }),
      ).pipe(Effect.map((ctx) => Context.get(ctx, GitRepository.Hooks)));
    }),
  );
  const collected = AfterPush.collected(cliEgress);
  return under(collected.layer).pipe(
    // On every exit, not only success: a landing the verb then fails after is
    // still a landing, and this process is the only one that can announce it or
    // wait for it.
    Effect.ensuring(
      collected.flush.pipe(
        Effect.andThen(deliveries.settle),
        Effect.ensuring(
          Effect.suspend(() =>
            activeEgress === null ? Effect.void : Effect.promise(() => activeEgress!.close()),
          ),
        ),
      ),
    ),
  );
};

/**
 * An SSH private key from disk.
 *
 * Read here rather than passed as a value so that no command takes key
 * material as an argument: a private key on a command line is a private key
 * in a shell history. The failure is deliberately specific — "no such file"
 * and "this key is encrypted" send a user to different places.
 */
export const readPrivateKey = Effect.fn("cli.readPrivateKey")(function* (
  location: string,
): Effect.fn.Return<PrivateKey, Invalid> {
  const contents = yield* Effect.try({
    try: () => fs.readFileSync(location, "utf8"),
    catch: () => new Invalid({ field: "key", reason: `cannot read ${location}` }),
  });
  const parsed = parsePrivateKey(contents);
  return Result.isFailure(parsed)
    ? yield* new Invalid({ field: "key", reason: `${location}: ${parsed.failure.reason}` })
    : parsed.success;
});

/**
 * The public half of a key, from whichever half the caller has on disk.
 *
 * A private key carries its own public half — `hub init` leans on the same
 * thing — and the `.pub` beside it often does not exist on the machine an
 * agent runs on, because what a secret store injects is the private key alone.
 * A command that only reads what it needs to *identify* a key should not make
 * the caller produce a file to be identified by.
 */
export const readAnyPublicKey = Effect.fn("cli.readAnyPublicKey")(function* (
  location: string,
): Effect.fn.Return<PublicKey, Invalid> {
  const contents = yield* Effect.try({
    try: () => fs.readFileSync(location, "utf8"),
    catch: () => new Invalid({ field: "key", reason: `cannot read ${location}` }),
  });
  const secret = parsePrivateKey(contents);
  if (Result.isSuccess(secret)) return secret.success.publicKey;

  // Reported against the public parse, not the private one: a caller who
  // passed a public key wants to hear what is wrong with it as a public key,
  // and one who passed a mangled private key learns the file is neither.
  const parsed = parsePublicKey(contents.trim());
  return Result.isFailure(parsed)
    ? yield* new Invalid({ field: "key", reason: `${location}: ${parsed.failure.reason}` })
    : parsed.success;
});

/** The public half of a key, as an `authorized_keys` line. */
export const readPublicKey = Effect.fn("cli.readPublicKey")(function* (location: string) {
  const contents = yield* Effect.try({
    try: () => fs.readFileSync(location, "utf8").trim(),
    catch: () => new Invalid({ field: "key", reason: `cannot read ${location}` }),
  });
  const parsed = parsePublicKey(contents);
  return Result.isFailure(parsed)
    ? yield* new Invalid({ field: "key", reason: `${location}: ${parsed.failure.reason}` })
    : formatPublicKey(parsed.success);
});

/**
 * A checkout, rather than one of the bare repositories under `--root`.
 *
 * The working-tree commands are the only ones that need files on disk, so
 * they take `--work` — a directory whose repository is `.git` inside it,
 * which is the layout `git` itself uses and the reason the two can be
 * pointed at the same directory.
 */
export const workFlag = Flag.String("work").pipe(
  Flag.optional,
  Flag.withDescription("Explicit checkout selector for extension commands"),
);

/** The checkout a working-tree command runs in, and where its paths are relative to. */
export class WorkPaths extends Context.Service<
  WorkPaths,
  { readonly root: string; readonly base: string }
>()("cli/WorkPaths") {}

/** A path argument as the checkout knows it: relative to its root, `/`-separated. */
export const workPath = Effect.fn("cli.workPath")(function* (value: string) {
  const paths = yield* WorkPaths;
  return (
    path.relative(paths.root, path.resolve(paths.base, value)).split(path.sep).join("/") || "."
  );
});

export const withWork = <A, E>(
  work: { readonly _tag: "None" } | { readonly _tag: "Some"; readonly value: string },
  effect: Effect.Effect<A, E, Repository | WorkTree | IndexStore | MergeState | WorkPaths>,
  options?: {
    /**
     * Refuse a `--work` that disagrees with `--work-tree` or `GIT_WORK_TREE`
     * rather than letting the latter win. For the working-tree verbs the two
     * are a repository and a checkout, and naming both is how git itself is
     * driven; for a verb that signs an account of one checkout, a selector
     * that lost in silence meant a signed exposure over whichever won, with
     * nothing to say the operator had named the other.
     */
    readonly oneCheckout?: boolean;
  },
) =>
  Effect.gen(function* () {
    const invocation = yield* GitInvocation;
    if (invocation.bare) {
      return yield* new Invalid({
        field: "bare",
        reason: "this command requires a work tree",
      });
    }
    if (
      options?.oneCheckout === true &&
      work._tag === "Some" &&
      invocation.workTree !== undefined &&
      path.resolve(invocation.workTree) !== path.resolve(invocation.cwd, work.value)
    ) {
      return yield* new Invalid({
        field: "work",
        reason: `--work names '${path.resolve(invocation.cwd, work.value)}' but --work-tree or GIT_WORK_TREE names '${invocation.workTree}'; name one checkout`,
      });
    }
    // `--work` is the extension's checkout selector: it chooses a repository
    // to discover. An explicit `--work-tree` or `GIT_WORK_TREE` already names
    // the checkout, and an explicit Git directory already selects its
    // metadata separately — so the selector fills in only what is unnamed.
    let selected = invocation;
    if (invocation.workTree === undefined && work._tag === "Some") {
      const location = path.resolve(invocation.cwd, work.value);
      selected =
        invocation.gitDir === undefined
          ? { ...invocation, cwd: location }
          : { ...invocation, workTree: location };
    }
    const found = yield* discoverRepository(selected);
    if (found === null || found.workTree === null) {
      return yield* new Invalid({
        field: "repository",
        reason: "not a Git work tree",
      });
    }
    // Paths are relative to where the command was run when that is inside
    // the checkout, and to the checkout itself otherwise.
    const relative = path.relative(found.workTree, invocation.cwd);
    const base =
      relative === ".." || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative)
        ? found.workTree
        : invocation.cwd;
    return yield* effect.pipe(
      Effect.provideService(WorkPaths, { root: found.workTree, base }),
      Effect.provide(
        GitRepository.layer.pipe(
          Layer.provide(GitRepository.hooksNoop),
          Layer.provide(stores(found.gitDir)),
          Layer.provideMerge(workspace(found.workTree, found.gitDir)),
          Layer.provideMerge(RedactionCache.beside(found.gitDir)),
        ),
      ),
    );
  });

/**
 * The repository a repo-scoped audit command should act on.
 *
 * The current checkout by default, an explicit bare repository under `--root`
 * when one is named (docs/telemetry.md §17, docs/context-pack.md §13). Two
 * paths rather than one because the two callers are genuinely different: a
 * person standing in a project has a `.git` to find, and a server
 * administering a directory of bare repositories has a name and no checkout.
 *
 * Hooks are noop on the discovery path. Nothing an audit verb does lands a ref
 * through `receive`, which is the only thing the chain runs for, so building
 * the delivery machinery here would be paying for a notification nobody sends.
 */
export const withDiscovered = <A, E>(
  root: string,
  repo: string,
  effect: Effect.Effect<A, E, Repository | GitRepository.Hooks>,
): Effect.Effect<A, E | Invalid, GitInvocation> => {
  if (repo !== "") return withRepo(root, repo, effect, { notify: false });

  return Effect.gen(function* () {
    // `--root` names a directory of bare repositories, and on its own it names
    // no repository at all. Ignored, a server script passing `--root /var/git`
    // — the shape every other verb in this CLI takes — audited whatever
    // checkout the process happened to be standing in and exited zero. Wrong
    // repository, right-looking answer.
    if (root !== "." && root !== "") {
      return yield* new Invalid({
        field: "repo",
        reason: "--root names a directory of repositories; name one in it with --repo",
      });
    }

    const found = yield* discoverRepository(yield* GitInvocation);
    if (found === null) {
      return yield* new Invalid({
        field: "repository",
        reason: "not a Git repository; name one with --repo, or run this inside a checkout",
      });
    }
    return yield* effect.pipe(
      Effect.provide(
        GitRepository.layer.pipe(
          Layer.provideMerge(GitRepository.hooksNoop),
          Layer.provide(stores(found.gitDir)),
          Layer.provideMerge(RedactionCache.beside(found.gitDir)),
        ),
      ),
    );
  });
};

/** Selects a bare repository under `--root`; empty means the current checkout. */
export const repoFlag = Flag.String("repo").pipe(
  Flag.withDefault(""),
  Flag.withDescription("A bare repository under --root, instead of the current checkout"),
);
