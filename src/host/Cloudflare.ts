/**
 * Cloudflare host: the repository as an alchemy-native Durable Object.
 *
 * `git/Durable.ts` is the same server under wrangler's test harness — one DO
 * per repository, `Api.layer` and `Router.layer` inside it. The difference
 * is where the bindings come from: there, `wrangler.test.json` plus a
 * generated `Env` interface; here, the R2 bucket is a value (`objects.ts`'s
 * `Objects`) and the binding, its type and the migration all follow from it.
 *
 * `DurableObjectState.storage` is the raw `DurableObjectStorage`, so the
 * backend in `git/Cloudflare.ts` plugs straight in, unchanged — the whole
 * point of having kept the ports platform-shaped.
 */
import * as Alchemy from "@alchemy.run/cloudflare";
import type * as Http from "alchemy/Http";
import { Config, Context, Effect, Layer, Stream } from "effect";
import { FetchHttpClient, HttpClient, HttpServerRequest, HttpServerResponse } from "effect/http";

import { stores } from "../git/Cloudflare.ts";
import * as GitCapacity from "../git/Capacity.cloudflare.ts";
import * as HeadCapacity from "../git/HeadCapacity.cloudflare.ts";
import * as GitMetadataCapacity from "../git/MetadataCapacity.cloudflare.ts";
import * as RegistryCapacity from "../server/RegistryCapacity.ts";
import type { Sql } from "../git/Sql.ts";
import * as GitRepository from "../git/Repository.ts";
import type { Repository } from "../git/Repository.ts";
import * as Api from "../server/Api.ts";
import { syntax as anchorSyntax } from "../hub/Anchor.syntax.ts";
import * as Auth from "../server/Auth.ts";
import { r2 as lfsR2 } from "../server/Lfs.cloudflare.ts";
import * as LfsCapacity from "../server/LfsCapacity.ts";
import * as Policy from "../server/Policy.ts";
import * as Snapshot from "../server/Snapshot.ts";
import * as SnapshotCapacity from "../server/SnapshotCapacity.ts";
import * as SnapshotPublisher from "../server/SnapshotPublisher.ts";
import { collects, normalize, readsStore, routeOf, settledWithin } from "../server/Route.ts";
import * as Remotes from "../server/Remotes.ts";
import * as Router from "../server/Router.ts";
import * as Sending from "../server/Sending.ts";
import * as Subscribers from "../server/Subscribers.ts";
import * as Webhooks from "../server/Webhooks.ts";
import * as RequestLimits from "../server/RequestLimits.ts";
import { Objects } from "../objects.ts";
import { Transport } from "../client/Transport.ts";
import * as Egress from "./Egress.cloudflare.ts";
import * as SshEgress from "./SshClient.cloudflare.ts";
import { SshTransport } from "../client/Ssh.ts";
import * as CloudflareRequest from "./CloudflareRequest.ts";
import * as CloudflareAdmission from "./CloudflareAdmission.ts";
import * as BackupAdmin from "./CloudflareBackupAdmin.ts";
import * as BackupFence from "./CloudflareBackupFence.ts";
import * as RequestUpload from "./RequestUpload.ts";
import * as ResponseDelivery from "./ResponseDelivery.ts";
import * as Provisioning from "../server/Provisioning.ts";
import * as ProvisioningState from "../server/ProvisioningState.ts";
import { Invalid, StorageFailure } from "../git/Error.ts";
import { isFingerprint } from "../crypto/SshSignature.ts";
import * as Ssh from "../server/Ssh.ts";
import * as SshRelay from "./SshRelay.ts";
import { ImportBudget } from "../git/Pack.ts";
import { bytesToHex } from "../git/Format.ts";

/**
 * What other scripts may call on a repository: it is an HTTP surface.
 *
 * An `HttpEffect` rather than a function of a `Request`, because that is what
 * alchemy's Durable Object bridge invokes — it hands the effect the request
 * through context (`makeRequestEffect(request, instance.fetch)`) instead of
 * calling it. A function here type-checks and then fails every request at the
 * edge, on the one path no test covers.
 */
export interface RepoBindings extends BackupAdmin.Interface {
  readonly fetch: Http.HttpEffect;
  /**
   * One SSH exec, relayed from the Worker's SSH front: `stdin` in, frames
   * out (see `SshRelay`). Private RPC, never routed from HTTP, so the key the
   * front attests is the key its SSH login proved.
   */
  readonly ssh: (
    request: SshRelay.Request,
    stdin: ReadableStream<Uint8Array>,
  ) => Effect.Effect<Stream.Stream<Uint8Array, StorageFailure>>;
}

export class Repo extends Alchemy.DurableObject<Repo, RepoBindings>()("Repo") {}

export default Repo.make(
  Effect.gen(function* () {
    // init: bind the bucket and resolve this instance's storage, once.
    const bucket = yield* Alchemy.R2.ReadWriteBucket(Objects);
    const state = yield* Alchemy.DurableObjectState;
    // Config reads must execute in the deploy-time initializer so Alchemy binds
    // them into the Worker environment; the nested runtime effect is too late.
    const lfsCapacity = yield* LfsCapacity.configuration().pipe(Effect.orDie);
    const gitCapacity = yield* GitCapacity.configuration().pipe(Effect.orDie);
    const headBytes = yield* HeadCapacity.configuration.pipe(Effect.orDie);
    const gitMetadataCapacity = yield* GitMetadataCapacity.configuration().pipe(Effect.orDie);
    const registryCapacity = yield* RegistryCapacity.configuration().pipe(Effect.orDie);
    const snapshotBytes = yield* SnapshotCapacity.configuration.pipe(Effect.orDie);
    const budgets = yield* RequestLimits.configuration().pipe(Effect.orDie);
    const admit = yield* CloudflareAdmission.make().pipe(Effect.orDie);
    const uploadIdleMs = yield* RequestUpload.configuration().pipe(Effect.orDie);
    const transport = Egress.make(yield* Egress.configuration().pipe(Effect.orDie));
    const sshDialer = SshEgress.trusted(yield* SshEgress.configuration().pipe(Effect.orDie));
    const allowAnonymousWrites = yield* Config.Boolean("ALLOW_ANONYMOUS_WRITES").pipe(
      Config.withDefault(false),
      Effect.orElseSucceed(() => false),
    );

    // The nested `Effect<Effect<…>>` is alchemy's DO contract, not a mistake:
    // the outer initializer discovers bindings and runs per activation; the
    // inner builds the instance's handlers with `RuntimeContext` available.
    // @effect-diagnostics-next-line returnEffectInGen:off
    return Effect.gen(function* () {
      // `raw` is RuntimeContext-coloured: available here, not at init.
      // SAFETY: Alchemy's R2 binding and the generated worker runtime types
      // disagree (their `Headers` differ) but describe the same runtime
      // object, so one conversion crosses that seam here and nowhere else.
      const r2: R2Bucket = (yield* bucket.raw) as never;
      const backup = BackupFence.make(state.raw.storage);

      /**
       * Built per instance, not per request: `Repository` is constructed
       * from the stores, so storage has to resolve when the layer is built.
       * That correspondence is why a repository maps onto a DO at all.
       */
      const layers = new Map<string, Layer.Layer<Repository>>();

      /**
       * The subscriber registry on this instance's own SQLite, beside the
       * refs it reports on — and serialized by the same input gate.
       */
      // SAFETY: workerd's `SqlStorage` satisfies the `Sql` port structurally
      // — same value domain, cursor with `toArray` — the declarations differ
      // only in Alchemy's wider `any[]` bindings parameter.
      const sql = state.raw.storage.sql as Sql;
      const subscribers = (repo: string) => Subscribers.sql(sql, repo, registryCapacity);

      /** The remotes this repository fetches from, on that same SQLite. */
      const remotes = (repo: string) => Remotes.sql(sql, repo, registryCapacity);
      const requestLimits = Layer.succeed(RequestLimits.RequestLimits)(budgets);
      const provisionState = yield* Effect.cached(
        ProvisioningState.make(sql, (work) => state.raw.storage.transactionSync(work)).pipe(
          Effect.orDie,
        ),
      );

      const live = (repo: string): Layer.Layer<Repository> => {
        const existing = layers.get(repo);
        if (existing !== undefined) return existing;
        // Delivery runs in `waitUntil`, so a slow receiver never adds its
        // latency to the push that triggered it — and so does forwarding, for
        // the same reason and under the same rule: a remote that is down must
        // not touch the push that has already been accepted.
        const detached = <A, E>(effect: Effect.Effect<A, E>) =>
          // `runPromiseWith` rather than `runPromise`: the work is detached
          // from this fiber, not from its services, and a fresh runtime would
          // drop the ones it was handed.
          Effect.context<never>().pipe(
            Effect.map((context) => {
              const release = backup.followup();
              state.raw.waitUntil(
                Effect.runPromiseWith(context)(Effect.ignore(effect)).finally(release),
              );
            }),
          );

        const afterPush = Layer.effect(
          GitRepository.Hooks,
          Effect.gen(function* () {
            const subscribed = yield* Subscribers.Subscribers;
            const client = yield* HttpClient.HttpClient;
            const registry = yield* Remotes.Remotes;
            return GitRepository.hooksAll([
              Webhooks.service({
                subscribers: subscribed,
                client: client.pipe(
                  HttpClient.transformResponse(
                    Effect.provideService(FetchHttpClient.Fetch, transport),
                  ),
                ),
                options: { background: detached },
              }),
              // The repository a forward pushes from is built when the push
              // lands, not when this layer is: it cannot be a dependency of
              // the hooks the repository itself depends on. See `Sending`.
              Sending.service({
                remotes: registry,
                using: (effect) =>
                  effect.pipe(
                    Effect.provideService(Transport, { fetch: transport }),
                    Effect.provideService(SshTransport, sshDialer),
                    Effect.provide(
                      GitRepository.layer.pipe(
                        Layer.provide(GitRepository.hooksNoop),
                        Layer.provideMerge(
                          stores({
                            bucket: r2,
                            repo,
                            storage: state.raw.storage,
                            capacity: gitCapacity,
                            metadata: gitMetadataCapacity,
                            headBytes,
                          }),
                        ),
                      ),
                    ),
                  ),
                options: { background: detached },
              }),
            ]);
          }),
        ).pipe(
          Layer.provide(Layer.mergeAll(subscribers(repo), remotes(repo), FetchHttpClient.layer)),
        );

        const built = GitRepository.layer.pipe(
          Layer.provide(afterPush),
          // `provideMerge`: `provide` would swallow the `Storage` identity the
          // cross-request memos key on, and two repositories in one namespace
          // would share every entry.
          Layer.provideMerge(
            stores({
              bucket: r2,
              repo,
              storage: state.raw.storage,
              capacity: gitCapacity,
              metadata: gitMetadataCapacity,
              headBytes,
            }),
          ),
        );
        layers.set(repo, built);
        return built;
      };

      /**
       * Response bodies still being read, per repository.
       *
       * The input gate reopens when the handler returns its `Response`, but an
       * upload-pack body reads objects as the client consumes it — so the same
       * thing is true here as on the node host, and `gc`, which is the only
       * caller that deletes, is the only one that waits. The wait is bounded:
       * a client that stalls must not postpone maintenance forever.
       */
      const delivering = new Map<string, Set<Promise<unknown>>>();
      const nothing: ReadonlySet<Promise<unknown>> = new Set();

      /** Count one delivery in flight; the returned function ends it. */
      const deliveringOf = (repo: string): (() => void) => {
        let finished: () => void = () => undefined;
        const done = new Promise<void>((resolve) => {
          finished = resolve;
        });
        const pending = delivering.get(repo) ?? new Set();
        pending.add(done);
        delivering.set(repo, pending);
        void done.then(() => {
          pending.delete(done);
          if (pending.size === 0) delivering.delete(repo);
        });
        return finished;
      };

      const track = (repo: string, response: Response): Response =>
        response.body === null ? response : ResponseDelivery.track(response, deliveringOf(repo));

      const awaitDelivery = (repo: string) => settledWithin(delivering.get(repo) ?? nothing);

      /**
       * The repository's router — JSON API and smart-HTTP — one per repository.
       *
       * Memoised for the same reason `live` is, and possible for the same
       * reason: the requester is kept *out* of the graph and arrives as a
       * per-request context instead. Rebuilding it per request reconstructs
       * the whole handler tree and opens a `Scope` nothing closes; baking the
       * requester in would answer every later request as the first caller.
       */
      const routers = new Map<
        string,
        (request: Request, requester: Context.Context<Auth.Requester>) => Promise<Response>
      >();

      const handlerOf = (repo: string) => {
        const existing = routers.get(repo);
        if (existing !== undefined) return existing;
        const built = Router.handler({
          transport,
          ssh: sshDialer,
          jsonBodyBytes: budgets.jsonBodyBytes,
          protocol: requestLimits,
          api: Api.layer(remotes(repo), anchorSyntax),
          services: live(repo).pipe(
            Layer.provideMerge(lfsR2({ bucket: r2, repo, capacity: lfsCapacity })),
            Layer.provideMerge(subscribers(repo)),
            Layer.provideMerge(openWrites),
          ),
        }).handle;
        routers.set(repo, built);
        return built;
      };

      /**
       * Challenge nonces for this instance.
       *
       * Built once, here: a layer rebuilt per request would hand out a nonce
       * from one map and look for it in another, so no native client could
       * ever complete a challenge.
       */
      const nonces = Auth.noncesInMemory();

      /**
       * The last refs snapshot each repository published; see `Snapshot.ts`.
       *
       * Republished synchronously after every request that can move refs and
       * *before* its response is acknowledged, so the front Worker's
       * stateless read path — which serves anonymous clones from R2 alone —
       * is never behind an acknowledged write. Invalidate before changing
       * refs; refuse the mutation when invalidation fails. Publication failure
       * then leaves reads with this authoritative Durable Object.
       */
      const mutate = yield* SnapshotPublisher.make((repo, previous) =>
        Effect.gen(function* () {
          const provisioning = yield* provisionState;
          if ((yield* provisioning.read(repo))?.status === "pending")
            return yield* new Invalid({
              field: "provisioning",
              reason: "authority installation is pending",
            });
          return yield* Snapshot.capture(previous);
        }).pipe(Effect.provide(live(repo))),
      ).pipe(Effect.provide(SnapshotPublisher.cloudflare(r2, state.raw.storage, snapshotBytes)));

      const provision = Effect.fn("CloudflareHost.provision")(function* (repo: string) {
        const provisioning = yield* provisionState;
        const saved = yield* provisioning.read(repo);
        if (saved?.status === "installed") return;
        const held = yield* Effect.tryPromise({
          try: () => r2.get(Provisioning.keyOf(repo)),
          catch: (cause) =>
            new StorageFailure({ operation: "provisioning.read", path: "provisioning", cause }),
        });
        if (held === null) {
          if (saved !== null)
            return yield* new Invalid({
              field: "provisioning",
              reason: "reserved artifact is unavailable",
            });
          return;
        }
        if (held.size > Provisioning.MAX_BYTES) {
          yield* Effect.promise(() => held.body.cancel());
          return yield* new Invalid({ field: "provisioning", reason: "artifact is too large" });
        }
        const bytes = yield* Effect.tryPromise({
          try: async () => new Uint8Array(await held.arrayBuffer()),
          catch: (cause) =>
            new StorageFailure({ operation: "provisioning.read", path: "provisioning", cause }),
        });
        const artifact = yield* Provisioning.decode(bytes, repo);
        const digest = yield* Effect.promise(async () =>
          bytesToHex(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes))),
        );
        const reservation = {
          digest,
          repoId: artifact.repoId,
          genesis: artifact.genesis,
          trust: artifact.trust,
        };
        yield* mutate(
          repo,
          Effect.gen(function* () {
            if ((yield* provisioning.reserve(repo, reservation)) === "installed") return;
            const repository = yield* GitRepository.Repository;
            yield* repository
              .unpack(Stream.make(artifact.pack))
              .pipe(Effect.provideService(ImportBudget, Provisioning.importLimits));
            yield* provisioning.publish(repo, reservation);
            yield* Effect.logInfo("repository authority provisioned", {
              component: "CloudflareHost",
              event: "provisioning_installed",
            });
          }).pipe(Effect.provide(live(repo))),
        );
      });

      /**
       * Whether writes to repositories with no genesis are served.
       *
       * Off unless the binding says so, like `serve --open`: such a repository
       * has no membership to authorize anybody with.
       */
      const openWrites = Policy.anonymousWrites(allowAnonymousWrites);

      /** The routing, over the platform request the bridge was handed. */
      const serve = (request: Request): Effect.Effect<Response> =>
        Effect.gen(function* () {
          const matched = routeOf(new URL(request.url).pathname);
          if (matched === null) {
            return Response.json({ _tag: "Invalid" }, { status: 400 });
          }
          const { repo } = matched;
          request = normalize(request, matched);

          const prepared = yield* provision(repo).pipe(
            Effect.tapError(() =>
              Effect.logError("repository provisioning unavailable; request refused", {
                component: "CloudflareHost",
                event: "provisioning_unavailable",
              }),
            ),
            Effect.result,
          );
          if (prepared._tag === "Failure")
            return new Response("repository provisioning unavailable", {
              status: 503,
              headers: { "cache-control": "no-store" },
            });

          const perform = Effect.gen(function* () {
            // Auth runs here because this is where the trust state is: the
            // guard reads the repository's own genesis and membership log. The
            // Worker in front of this is a router and holds no secret — there is
            // nothing for it to authenticate with.
            const guarded = yield* Auth.guard(request).pipe(
              Effect.provide(
                Layer.mergeAll(
                  live(repo),
                  nonces,
                  openWrites,
                  // The edge routed this request here under the host configured
                  // for this Worker, so the URL's host is the destination and
                  // not the client's to choose. See `Auth.arrivedAtRequestUrl`.
                  Auth.arrivedAtRequestUrl(request),
                ),
              ),
              Effect.tapError(() =>
                Effect.logError("authorization storage unavailable; request refused", {
                  component: "CloudflareHost",
                  operation: "authenticate",
                  event: "authorization_unavailable",
                }),
              ),
              Effect.orElseSucceed(() => ({
                denied: new Response("authentication unavailable", {
                  status: 503,
                  headers: { "cache-control": "no-store" },
                }),
                authenticated: Auth.anonymous,
              })),
            );
            if (guarded.denied !== null) return guarded.denied;
            return yield* Effect.promise(async () => {
              if (collects(request)) await awaitDelivery(repo);
              const response = await handlerOf(repo)(
                request,
                Auth.requesterContext(guarded.authenticated),
              );
              return readsStore(request) ? track(repo, response) : response;
            }).pipe(
              // The router owns a separate runtime. Its Request signal still
              // cancels a disconnected upload, but abandoning its Promise here
              // would publish a snapshot while that runtime could still write.
              Effect.uninterruptible,
            );
          });
          if (request.method === "GET" || request.method === "HEAD") return yield* perform;
          return yield* mutate(repo, perform).pipe(
            Effect.catchTag("StorageFailure", () =>
              Effect.succeed(new Response("snapshot invalidation unavailable", { status: 503 })),
            ),
          );
        });

      /**
       * One SSH exec on this repository: provisioned, authorized and, for a
       * push, published exactly as the HTTP path does. Resolves to the exit
       * status; every refusal is an `ERR` line on the channel.
       */
      const sshExec = Effect.fn("CloudflareHost.ssh")(function* (
        request: SshRelay.Request,
        channel: Ssh.Channel,
      ) {
        const refuse = (reason: string) => Effect.promise(() => Ssh.refuse(channel, reason));
        const { repo, service, key, gitProtocol } = request;
        if (!isFingerprint(key)) return yield* refuse("unrecognised key");
        if ((yield* Effect.result(provision(repo)))._tag === "Failure") {
          return yield* refuse("repository provisioning unavailable");
        }
        const outcome = yield* Auth.authenticate({
          key,
          capability: Auth.serviceCapability(service),
        }).pipe(
          Effect.provide(
            Layer.mergeAll(live(repo), nonces, openWrites, Auth.requestAudience(null)),
          ),
          Effect.result,
        );
        if (outcome._tag === "Failure") return yield* refuse("authentication unavailable");
        if (!outcome.success.ok) return yield* refuse(outcome.success.reason);

        const serve = Ssh.serve(channel, { service, path: repo }, gitProtocol).pipe(
          Effect.provideService(Auth.Requester, outcome.success.authenticated),
          Effect.provide(Layer.mergeAll(live(repo), openWrites, requestLimits)),
        );
        if (service === "git-receive-pack") {
          return yield* mutate(repo, serve).pipe(
            Effect.catch(() => refuse("snapshot invalidation unavailable")),
          );
        }
        // A fetch reads objects for as long as it runs; `gc` waits for it.
        return yield* Effect.acquireUseRelease(
          Effect.sync(() => deliveringOf(repo)),
          () => serve,
          (finished) => Effect.sync(finished),
        );
      });

      /**
       * The same fences an HTTP request passes: the backup lease, then
       * admission's capacity and deadline. `admit` speaks `Response`, so the
       * exec is carried through it as one.
       */
      const sshAdmitted = (request: SshRelay.Request, channel: Ssh.Channel) =>
        Effect.gen(function* () {
          const lease = yield* Effect.try({ try: backup.enter, catch: () => null }).pipe(
            Effect.result,
          );
          if (lease._tag === "Failure") {
            return yield* Effect.promise(() =>
              Ssh.refuse(channel, "repository backup in progress"),
            );
          }
          let code = 1;
          const answered = yield* admit(
            sshExec(request, channel).pipe(
              Effect.map((exit) => {
                code = exit;
                return new Response(null, { status: 204 });
              }),
            ),
          ).pipe(Effect.ensuring(Effect.sync(lease.success)));
          if (answered.status === 503) {
            return yield* Effect.promise(() => Ssh.refuse(channel, "request capacity exhausted"));
          }
          return answered.status === 204 ? code : 1;
        });

      return {
        ...BackupAdmin.make(state.raw.storage, state.raw.id.toString(), backup),
        ssh: (request: SshRelay.Request, stdin: ReadableStream<Uint8Array>) =>
          Effect.gen(function* () {
            const run = Effect.runPromiseWith(yield* Effect.context<never>());
            const frames = SshRelay.serve(stdin, (channel) => run(sshAdmitted(request, channel)));
            return Stream.fromReadableStream({
              evaluate: () => frames,
              onError: (cause) => new StorageFailure({ operation: "ssh.relay", path: "", cause }),
            });
          }),
        fetch: Effect.gen(function* () {
          const incoming = yield* HttpServerRequest.HttpServerRequest;
          // SAFETY: the platform request, headers and body intact — the effect
          // wrapper was built from it, so `source` is that very object rather
          // than a rebuild of it.
          const original = incoming.source as Request;
          // oxlint-disable-next-line effecttsgo/abort-controller-in-effect -- Aborted on demand by the admission callback, not at scope close, so Effect.abortSignal does not apply.
          const cancellation = new AbortController();
          const upload = RequestUpload.open(
            original,
            AbortSignal.any([original.signal, cancellation.signal]),
            uploadIdleMs,
          );
          const request = upload.request;
          return yield* CloudflareRequest.respond(
            admit(
              backup.respond(serve(request)),
              () => cancellation.abort(),
              Effect.promise(() => upload.idle),
            ).pipe(Effect.ensuring(Effect.sync(upload.close)), Effect.map(HttpServerResponse.raw)),
            request.signal,
            "CloudflareHost",
          );
        }),
      };
    });
    // One binding implementation serves both phases: at deploy time it
    // registers `r2_bucket` on the host Worker, at runtime it builds the
    // client. Its own requirements are absorbed by `.make()`.
  }).pipe(Effect.provide(Alchemy.R2.ReadWriteBucketBinding)),
);
