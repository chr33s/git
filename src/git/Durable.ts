/**
 * The repository as a Durable Object — the integration harness entry point.
 * The deployable Worker is `worker.ts` via the alchemy stack; this one exists
 * so the same server can be driven end to end inside real workerd by
 * `Cloudflare.integration.ts`.
 *
 * One instance per repository is forced, not chosen: `Repository` is built
 * from `ObjectStore` and `RefStore`, so storage must resolve when the layer
 * is built rather than when a request arrives. The platform supplies two
 * things the other backends build by hand — the input gate serializes
 * `RefStore.apply`'s check-then-write, and instances are isolated by name.
 */
import { DurableObject } from "cloudflare:workers";
import { type Identity, parsePrivateKey } from "@chr33s/ssh";
import { Context, Effect, Layer } from "effect";
import { FetchHttpClient, HttpClient, HttpRouter, HttpServerResponse } from "effect/http";

import { registryContract } from "../artifacts/Registry.contract.ts";
import { sqlite } from "../artifacts/Sqlite.ts";
import { sqliteCapacityContract } from "../artifacts/Sqlite.capacity.contract.ts";
import { sqliteFailureContract } from "../artifacts/Sqlite.failure.contract.ts";
import * as Api from "../server/Api.ts";
import { syntax as anchorSyntax } from "../hub/Anchor.syntax.ts";
import * as Auth from "../server/Auth.ts";
import { isFingerprint } from "../crypto/SshSignature.ts";
import * as SshFront from "../host/SshFront.ts";
import * as SshEgress from "../host/SshClient.cloudflare.ts";
import * as SshRelay from "../host/SshRelay.ts";
import { commaList } from "../text.ts";
import * as Ssh from "../server/Ssh.ts";
import * as Policy from "../server/Policy.ts";
import { r2 as lfsR2 } from "../server/Lfs.cloudflare.ts";
import * as Remotes from "../server/Remotes.ts";
import * as Sending from "../server/Sending.ts";
import { collects, normalize, readsStore, routeOf, settledWithin } from "../server/Route.ts";
import * as Router from "../server/Router.ts";
import * as Subscribers from "../server/Subscribers.ts";
import * as Webhooks from "../server/Webhooks.ts";
import { stores } from "./Cloudflare.ts";
import { collector } from "./Conformance.ts";
import * as GitRepository from "./Repository.ts";
import { Repository } from "./Repository.ts";
import { storeContract } from "./Store.contract.ts";
import { requestUploadContract } from "../host/RequestUpload.contract.ts";
import { responseDeliveryContract } from "../host/ResponseDelivery.contract.ts";
import { lfsCapacityContract } from "../server/LfsCapacity.cloudflare.contract.ts";
import { lfsCancellationContract } from "../server/Lfs.cloudflare.contract.ts";
import { cloudflareMutationContract } from "./Cloudflare.mutations.contract.ts";
import { cloudflareRefsContract } from "./Cloudflare.refs.contract.ts";
import { cloudflareCorruptionContract } from "./Cloudflare.corruption.contract.ts";
import { gitCapacityContract } from "./Capacity.cloudflare.contract.ts";
import { headCapacityContract } from "./HeadCapacity.cloudflare.contract.ts";
import { metadataCapacityContract } from "./MetadataCapacity.cloudflare.contract.ts";
import { registryCapacityContract } from "../server/RegistryCapacity.contract.ts";

/**
 * This worker's bindings, as `wrangler.test.json` provides them. Declared by
 * hand rather than using the generated `Env` so the dependency points the
 * right way: the types follow the config this entry point actually runs
 * under.
 */
interface TestEnv {
  readonly ENABLE_CONFORMANCE?: string;
  /**
   * `"1"` serves writes to repositories that have no genesis.
   *
   * Off unless set, like `serve --open`: such a repository has no membership
   * to authorize anybody, and a host that wrote to them by default would be
   * an open write endpoint nobody asked for.
   */
  readonly ALLOW_ANONYMOUS_WRITES?: string;
  readonly GIT_OBJECTS: R2Bucket;
  readonly GIT_REPO: DurableObjectNamespace<GitRepo>;
  /** OpenSSH private key text; set, it turns on the `connect` handler's SSH. */
  readonly SSH_HOST_KEY?: string;
  /**
   * `host:port` destinations `ssh://` remotes may dial, comma-separated and
   * taken as written. Harness-only: the deployed host's `GIT_EGRESS_TRUSTED_SSH`
   * refuses addresses and localhost, which is all a local test can reach.
   */
  readonly HARNESS_SSH_TRUSTED?: string;
}

export class GitRepo extends DurableObject<TestEnv> {
  #layer: Layer.Layer<Repository> | null = null;

  #subscribers: Layer.Layer<Subscribers.Subscribers> | null = null;
  #remotes: Layer.Layer<Remotes.Remotes> | null = null;
  #nonceStore: Layer.Layer<Auth.Nonces> | null = null;
  /**
   * This repository's router — JSON API and smart-HTTP — built once per instance.
   *
   * The requester is deliberately *not* in the graph it is built from: it
   * arrives as a per-request context instead. A router rebuilt per request
   * reconstructs the whole handler tree and opens a `Scope` this class never
   * closes, and one with the requester baked in would answer every later
   * request as whoever made the first.
   */
  #handle:
    | ((request: Request, requester: Context.Context<Auth.Requester>) => Promise<Response>)
    | null = null;

  /** The registry on this instance's own SQLite, beside the refs. */
  #registry(repo: string): Layer.Layer<Subscribers.Subscribers> {
    this.#subscribers ??= Subscribers.sql(this.ctx.storage.sql, repo);
    return this.#subscribers;
  }

  /** The remotes this repository fetches from, on that same SQLite. */
  #remoteRegistry(repo: string): Layer.Layer<Remotes.Remotes> {
    this.#remotes ??= Remotes.sql(this.ctx.storage.sql, repo);
    return this.#remotes;
  }

  /**
   * Challenge nonces for this instance.
   *
   * In memory, and per Durable Object, which is the right scope: one instance
   * is one repository, and a nonce is only meaningful against the repository
   * that issued it. An evicted instance forgets them, and a client whose nonce
   * is no longer recognised is told to ask for another — a retry, not a
   * failure worth persisting through.
   */
  /**
   * Whether this host serves writes to repositories with no genesis.
   *
   * Exactly the spellings `Config.Boolean` accepts, and exactly as it accepts
   * them — case-sensitively, `y` included — because that is what the Worker
   * beside this reads the very same variable with. A list that merely looked
   * similar was the same defect in a smaller size: `=y` opened one host and
   * not the other, `=TRUE` opened the other and not the one, and a security
   * switch that means different things on two hosts is worse than one that
   * means nothing.
   */
  #openWrites(): Layer.Layer<Auth.AnonymousWrites> {
    const value = this.env.ALLOW_ANONYMOUS_WRITES ?? "";
    return Policy.anonymousWrites(["true", "yes", "on", "1", "y"].includes(value));
  }

  #nonces(): Layer.Layer<Auth.Nonces> {
    this.#nonceStore ??= Auth.noncesInMemory();
    return this.#nonceStore;
  }

  /** Built once per instance: the DO is the unit of isolation, not the request. */
  #live(repo: string): Layer.Layer<Repository> {
    // Delivery runs in `waitUntil`, and so does forwarding: a remote that is
    // down must not touch a push that has already been accepted.
    const detached = <A, E>(effect: Effect.Effect<A, E>) =>
      // `runPromiseWith` rather than `runPromise`: the work is detached from
      // this fiber, not from its services, and a fresh runtime would drop the
      // ones it was handed.
      Effect.context<never>().pipe(
        Effect.map((context) => {
          this.ctx.waitUntil(Effect.runPromiseWith(context)(Effect.ignore(effect)));
        }),
      );

    // `function*` does not carry `this`, and the forward needs the bindings.
    const bucket = this.env.GIT_OBJECTS;
    const storage = this.ctx.storage;

    const afterPush = Layer.effect(
      GitRepository.Hooks,
      Effect.gen(function* () {
        const subscribed = yield* Subscribers.Subscribers;
        const client = yield* HttpClient.HttpClient;
        const registry = yield* Remotes.Remotes;
        return GitRepository.hooksAll([
          Webhooks.service({
            subscribers: subscribed,
            client,
            options: { background: detached },
          }),
          // The repository a forward pushes from is built when the push lands,
          // not when this layer is: it cannot be a dependency of the hooks the
          // repository itself depends on. See `Sending`.
          Sending.service({
            remotes: registry,
            using: (effect) =>
              effect.pipe(
                Effect.provide(
                  GitRepository.layer.pipe(
                    Layer.provide(GitRepository.hooksNoop),
                    Layer.provideMerge(stores({ bucket, repo, storage })),
                  ),
                ),
              ),
            options: { background: detached },
          }),
        ]);
      }),
    ).pipe(
      Layer.provide(
        Layer.mergeAll(this.#registry(repo), this.#remoteRegistry(repo), FetchHttpClient.layer),
      ),
    );

    this.#layer ??= GitRepository.layer.pipe(
      Layer.provide(afterPush),
      // `provideMerge`: `provide` would swallow the `Storage` identity the
      // cross-request memos key on.
      Layer.provideMerge(stores({ bucket: this.env.GIT_OBJECTS, repo, storage: this.ctx.storage })),
    );
    return this.#layer;
  }

  /**
   * Response bodies still being read.
   *
   * The input gate reopens when a handler returns its `Response`, but a pack
   * or an archive reads objects as the client consumes it — so collection,
   * the one caller that deletes, waits for these before it starts. Bounded:
   * a client that stalls must not postpone maintenance forever.
   */
  readonly #delivering = new Set<Promise<unknown>>();

  #track(response: Response): Response {
    if (response.body === null) return response;
    let finished: () => void = () => undefined;
    const done = new Promise<void>((resolve) => {
      finished = resolve;
    });
    this.#delivering.add(done);
    void done.then(() => this.#delivering.delete(done));

    return new Response(
      response.body.pipeThrough(
        new TransformStream({
          flush: () => finished(),
          // A client that goes away cancels the stream rather than ending it.
          cancel: () => finished(),
        }),
      ),
      response,
    );
  }

  override async fetch(request: Request): Promise<Response> {
    const matched = routeOf(new URL(request.url).pathname);
    if (matched === null) return Response.json({ _tag: "Invalid" }, { status: 400 });
    const { repo } = matched;
    request = normalize(request, matched);

    // Auth runs here rather than at the edge because this is where the trust
    // state is: the guard reads the repository's own genesis and membership
    // log. A repository with no genesis is not hub-enabled and stays open,
    // which is what every repository that predates this was.
    const guarded = await Effect.runPromise(
      Auth.guard(request).pipe(
        Effect.provide(
          Layer.mergeAll(
            this.#live(repo),
            this.#nonces(),
            this.#openWrites(),
            // Reached through the Worker's own routing, so the URL's host is
            // the destination rather than a header a client set. See
            // `Auth.arrivedAtRequestUrl`.
            Auth.arrivedAtRequestUrl(request),
          ),
        ),
        // As the other two hosts do: a repository whose identity cannot be
        // read is unavailable, not open, and not an exception out of `fetch`.
        Effect.orElseSucceed(() => ({
          denied: new Response("authentication unavailable", { status: 503 }),
          authenticated: Auth.anonymous,
        })),
      ),
    );
    if (guarded.denied !== null) return guarded.denied;
    // `gc` is the request that deletes objects a body may still be reading.
    if (collects(request)) await settledWithin(this.#delivering);

    // Built once per instance like the layer it wraps. Never disposed: its
    // lifetime is the Durable Object's. Who the requester is travels as the
    // per-call context, not as instance state: the `await` above reopens the
    // input gate, so a field would be whatever the *last* request through the
    // door set it to.
    const trusted = new Set(commaList(this.env.HARNESS_SSH_TRUSTED ?? ""));
    this.#handle ??= Router.handler({
      ssh: SshEgress.make((host, port) => trusted.has(`${host}:${port}`)),
      api: Api.layer(this.#remoteRegistry(repo), anchorSyntax),
      services: this.#live(repo).pipe(
        Layer.provideMerge(lfsR2({ bucket: this.env.GIT_OBJECTS, repo })),
        Layer.provideMerge(this.#registry(repo)),
        Layer.provideMerge(this.#openWrites()),
      ),
      routes: Layer.mergeAll(
        HttpRouter.add(
          "*",
          "/:repo/conformance",
          this.#reported(() => this.#conformance(repo)),
        ),
        HttpRouter.add(
          "*",
          "/:repo/registry-conformance",
          this.#reported(() => this.#registryConformance()),
        ),
      ),
    }).handle;
    const response = await this.#handle(request, Auth.requesterContext(guarded.authenticated));
    return readsStore(request) ? this.#track(response) : response;
  }

  /**
   * One SSH exec, relayed from the Worker's SSH front: private RPC, never
   * routed from HTTP, so the key the front attests is the key that logged in.
   */
  ssh(request: SshRelay.Request, stdin: ReadableStream<Uint8Array>): ReadableStream<Uint8Array> {
    const { repo, service, key, gitProtocol } = request;
    return SshRelay.serve(stdin, async (channel) => {
      if (!isFingerprint(key)) return Ssh.refuse(channel, "unrecognised key");
      const outcome = await Effect.runPromise(
        Auth.authenticate({ key, capability: Auth.serviceCapability(service) }).pipe(
          Effect.provide(
            Layer.mergeAll(
              this.#live(repo),
              this.#nonces(),
              this.#openWrites(),
              Auth.requestAudience(null),
            ),
          ),
          Effect.result,
        ),
      );
      if (outcome._tag === "Failure") return Ssh.refuse(channel, "authentication unavailable");
      if (!outcome.success.ok) return Ssh.refuse(channel, outcome.success.reason);
      const run = Effect.runPromise(
        Ssh.serve(channel, { service, path: repo }, gitProtocol).pipe(
          Effect.provideService(Auth.Requester, outcome.success.authenticated),
          Effect.provide(Layer.mergeAll(this.#live(repo), this.#openWrites())),
        ),
      );
      // A fetch reads objects for as long as it runs; see `#delivering`.
      if (service === "git-upload-pack") {
        this.#delivering.add(run);
        void run.finally(() => this.#delivering.delete(run)).catch(() => undefined);
      }
      return await run;
    });
  }

  /**
   * A conformance run as a route, its failure as the reason.
   *
   * The harness reports whatever body comes back; a rejection surfaced as the
   * router's empty 500 would leave it saying only "unexpected status".
   */
  #reported(run: () => Promise<Response>) {
    return Effect.tryPromise(run).pipe(
      Effect.catch((error) =>
        Effect.succeed(
          Response.json({ _tag: "Failed", message: String(error.cause) }, { status: 500 }),
        ),
      ),
      Effect.map(HttpServerResponse.raw),
    );
  }

  /**
   * Runs the storage contract against this instance's own R2 + SQLite and
   * returns the results.
   *
   * The test process lives outside workerd and cannot reach `storage.sql`, so
   * the suite runs here and the outcome crosses as JSON. Gated on a var that
   * only `wrangler.test.json` sets, so it does not exist in a real deployment.
   */
  async #conformance(repo: string): Promise<Response> {
    if (this.env.ENABLE_CONFORMANCE !== "1") {
      return Response.json({ _tag: "NotFound" }, { status: 404 });
    }

    const bucket = this.env.GIT_OBJECTS;
    const storage = this.ctx.storage;
    const { report, runner } = collector();
    responseDeliveryContract(runner);
    requestUploadContract(runner);
    lfsCancellationContract(bucket, repo, runner);
    lfsCapacityContract(bucket, repo, runner);
    cloudflareMutationContract(bucket, repo, runner);
    cloudflareRefsContract(storage, repo, runner);
    cloudflareCorruptionContract(storage, repo, runner);
    headCapacityContract(storage, repo, runner);
    gitCapacityContract(bucket, storage, repo, runner);
    metadataCapacityContract(storage, repo, runner);
    registryCapacityContract(storage.sql, runner);

    storeContract(
      "Cloudflare",
      {
        run: (effect) =>
          Effect.runPromise(
            effect.pipe(
              // A fresh namespace per test, so the suite starts empty without
              // needing a fresh Durable Object each time.
              Effect.provide(stores({ bucket, repo: `${repo}/${crypto.randomUUID()}`, storage })),
            ),
          ),
      },
      runner,
    );

    return Response.json(await report());
  }

  /**
   * The registry/token contract against this instance's own SQLite — the
   * durable form a Workers-hosted Artifacts provider would use, proven in
   * the runtime that would host it rather than against `node:sqlite`.
   */
  async #registryConformance(): Promise<Response> {
    if (this.env.ENABLE_CONFORMANCE !== "1") {
      return Response.json({ _tag: "NotFound" }, { status: 404 });
    }

    const sql = this.ctx.storage.sql;
    const { report, runner } = collector();
    const registrySql = {
      exec: sql.exec.bind(sql),
      transactionSync: this.ctx.storage.transactionSync.bind(this.ctx.storage),
    };

    registryContract(
      "Durable Object SQLite",
      {
        run: (effect) => {
          // Empty tables per test — before the layer is built, since building
          // it is what creates them. One DO instance runs every case.
          sql.exec(`DROP TABLE IF EXISTS repos`);
          sql.exec(`DROP TABLE IF EXISTS tokens`);
          return Effect.runPromise(effect.pipe(Effect.provide(sqlite(registrySql))));
        },
      },
      runner,
    );

    sqliteFailureContract((body) => body(registrySql), runner);
    sqliteCapacityContract((body) => {
      sql.exec("DROP TABLE IF EXISTS repos");
      sql.exec("DROP TABLE IF EXISTS tokens");
      return body(registrySql);
    }, runner);

    return Response.json(await report());
  }
}

let hostKey: Promise<Identity> | null = null;

/** Router: resolve `/:repo` to its instance. */
export default {
  async fetch(request: Request, env: TestEnv): Promise<Response> {
    const route = routeOf(new URL(request.url).pathname);
    if (route === null) return new Response("No repository in URL", { status: 400 });
    // The instance is keyed on the stripped name, so `/repo` and `/repo.git`
    // reach the same Durable Object rather than two empty ones.
    return env.GIT_REPO.get(env.GIT_REPO.idFromName(route.repo)).fetch(normalize(request, route));
  },

  /**
   * Inbound TCP as SSH. The repository is named only by the exec, after
   * login, so SSH ends here and each exec is relayed to its instance.
   */
  async connect(socket: Socket, env: TestEnv): Promise<void> {
    if (env.SSH_HOST_KEY === undefined) return socket.close();
    hostKey ??= parsePrivateKey(env.SSH_HOST_KEY);
    await SshFront.handle(
      {
        readable: socket.readable,
        writable: socket.writable,
        closed: socket.closed,
        close: () => socket.close(),
      },
      {
        hostKey: await hostKey,
        exec: async ({ exec, key, gitProtocol, channel }) => {
          const route = routeOf(exec.path);
          if (route === null || route.rest !== "")
            return Ssh.refuse(channel, "bad repository name");
          const frames = await env.GIT_REPO.get(env.GIT_REPO.idFromName(route.repo)).ssh(
            { repo: route.repo, service: exec.service, key, gitProtocol },
            channel.stdin,
          );
          return SshRelay.deliver(frames, channel);
        },
      },
    );
  },
} satisfies ExportedHandler<TestEnv>;
