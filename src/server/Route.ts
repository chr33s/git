/**
 * URL → repository name, in one place.
 *
 * `git clone http://host/repo.git` and `http://host/repo` name the same
 * repository — git appends the suffix on its own when the URL has none, so a
 * server that treats them as two names hands the same user two empty
 * repositories depending on how they typed it. The suffix is stripped here,
 * once, rather than in each host's router.
 *
 * The name is also the storage key (a directory on node, a Durable Object name
 * on Cloudflare), so validation belongs on the same seam: no traversal, no
 * leading dot, and nothing outside the character set git itself accepts.
 */

/** No traversal, no hidden files, no path separators. */
const REPO_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]*$/;

/**
 * The longest path segment a name may be.
 *
 * A file name's limit on every filesystem node serves from, so a repository
 * directory can always be created. The router matches a name as one path
 * parameter and is configured with this same bound (`server/Router.ts`), so
 * a name this function accepts is one a route can match.
 */
export const MAX_SEGMENT = 255;

/**
 * Names the origin has already spent.
 *
 * The browser UI serves from `/hub/...` (`UI_PREFIX`), so a repository called
 * `hub` would be unreachable — `/hub/tasks` reads as this application's Tasks screen, not as
 * that repository's `tasks` route. Rejecting the name here is what keeps the
 * ambiguity from ever being created: the hosts branch on `/hub` before they
 * call `routeOf`, and no storage key can collide with the branch they take.
 */
export const UI_PREFIX = "/hub";

/** Where a request for the origin root belongs: the screen the shell opens by default. */
export const UI_HOME = `${UI_PREFIX}/code`;

const RESERVED: readonly string[] = [UI_PREFIX.slice(1)];

/** Whether the UI, rather than a repository, answers for this first segment. */
export const reserved = (name: string): boolean => RESERVED.includes(name);

export interface Route {
  /** Suffix stripped, validated. */
  readonly repo: string;
  /** The first path segment after the repository, `""` at the root. */
  readonly route: string;
  /** Everything after the repository, no leading slash. */
  readonly rest: string;
}

/**
 * `null` when the first segment is missing or is not a usable name — the
 * caller answers 400, rather than creating storage under an attacker's key.
 */
export const routeOf = (pathname: string): Route | null => {
  // Refuse `;` anywhere in the path so path-parameter delimiters can never
  // split guard classification from router dispatch.
  if (pathname.includes(";")) return null;
  const segments = pathname.split("/").filter((segment) => segment !== "");
  const first = segments[0];
  if (first === undefined) return null;

  // Only the trailing `.git` is a suffix; `my.git.repo` keeps its name.
  const repo = first.endsWith(".git") ? first.slice(0, -4) : first;
  if (
    first.length > MAX_SEGMENT ||
    !REPO_NAME.test(repo) ||
    repo.includes("..") ||
    reserved(repo)
  ) {
    return null;
  }

  return { repo, route: segments[1] ?? "", rest: segments.slice(1).join("/") };
};

/**
 * Whether this request is the one that deletes objects.
 *
 * A host serializes handlers, but a pack body keeps reading the store after
 * its handler returned, so collection is the single caller that has to wait
 * for the bodies still in flight. Recognising it is routing, which is why the
 * rule lives here instead of once per host.
 */
export const collects = (request: Request): boolean => {
  if (request.method !== "POST") return false;
  const segments = new URL(request.url).pathname.split("/").filter((segment) => segment !== "");
  return segments.at(-1) === "gc";
};

/**
 * Whether this request's body reads the object store.
 *
 * What collection waits for: a pack or an archive reads objects as the client
 * consumes it. LFS content lives beside the store under `lfs/`, and `gc` never
 * deletes it, so a slow LFS download is nothing collection has to wait out.
 */
export const readsStore = (request: Request): boolean => {
  const segments = new URL(request.url).pathname.split("/").filter((segment) => segment !== "");
  return !(segments[1] === "info" && segments[2] === "lfs");
};

/**
 * How long collection waits for those bodies.
 *
 * Bounded because the wait is on a client's pace: a stalled clone must not
 * postpone maintenance forever. Exceeding it is rare enough to accept the
 * narrow window it reopens — and gc's reflog grace covers recent objects.
 */
export const DELIVERY_WAIT_MS = 30_000;

/**
 * Wait for those bodies, but not past the bound.
 *
 * The timer is cleared rather than left to fire: on node an armed `setTimeout`
 * keeps the event loop alive, so a server that answered one `gc` would refuse
 * to exit for the full wait afterwards.
 */
export const settledWithin = async (
  pending: Iterable<Promise<unknown>>,
  withinMs: number = DELIVERY_WAIT_MS,
): Promise<void> => {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const bound = new Promise<void>((resolve) => {
    timer = setTimeout(resolve, withinMs);
  });
  try {
    await Promise.race([Promise.allSettled(pending), bound]);
  } finally {
    clearTimeout(timer);
  }
};

/**
 * The same request with the repository segment normalised out of the path.
 *
 * Handlers match on the tail (`info/refs`, `git-upload-pack`), so a request
 * that arrived as `/repo.git/info/refs` has to reach them looking like
 * `/repo/info/refs` — otherwise the suffix leaks into every downstream match.
 */
export const normalize = (request: Request, route: Route): Request => {
  const url = new URL(request.url);
  const normalized = `/${route.repo}${route.rest === "" ? "" : `/${route.rest}`}`;
  if (url.pathname === normalized) return request;
  url.pathname = normalized;
  return new Request(url, request);
};
