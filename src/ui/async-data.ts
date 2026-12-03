/**
 * A request's lifecycle, as a Model value.
 *
 * `effect/ui` loads data with queries; this application loads it with
 * Commands whose answers are Messages, so the Model has to hold "not asked
 * yet", "asked", "answered", "refused" and "answered before, asking again" as
 * facts a view can render. Six states, because the cards read "no data" as
 * "this repository has none" and a re-read must keep the last answer on
 * screen (`Refreshing`) or keep it beside the reason it could not be renewed
 * (`Stale`).
 */
import { Option, Schema } from "effect";
import { dual } from "effect/Function";

export interface Idle {
  readonly _tag: "Idle";
}
export interface Loading {
  readonly _tag: "Loading";
}
export interface Refreshing<A> {
  readonly _tag: "Refreshing";
  readonly data: A;
}
export interface Failure<E> {
  readonly _tag: "Failure";
  readonly error: E;
}
export interface Stale<A, E> {
  readonly _tag: "Stale";
  readonly error: E;
  readonly data: A;
}
export interface Success<A> {
  readonly _tag: "Success";
  readonly data: A;
}

export type AsyncData<A, E> =
  | Idle
  | Loading
  | Refreshing<A>
  | Failure<E>
  | Stale<A, E>
  | Success<A>;

export const Idle = (): Idle => ({ _tag: "Idle" });
export const Loading = (): Loading => ({ _tag: "Loading" });
export const Refreshing = <A>(payload: { readonly data: A }): Refreshing<A> => ({
  _tag: "Refreshing",
  data: payload.data,
});
export const Failure = <E>(payload: { readonly error: E }): Failure<E> => ({
  _tag: "Failure",
  error: payload.error,
});
export const Stale = <A, E>(payload: { readonly error: E; readonly data: A }): Stale<A, E> => ({
  _tag: "Stale",
  error: payload.error,
  data: payload.data,
});
export const Success = <A>(payload: { readonly data: A }): Success<A> => ({
  _tag: "Success",
  data: payload.data,
});
export const succeed = <A>(data: A): Success<A> => Success({ data });
export const fail = <E>(error: E): Failure<E> => Failure({ error });

/** The Model field's Schema for a data and an error Schema. */
export const schema = <A extends Schema.Constraint, E extends Schema.Constraint>(
  data: A,
  error: E,
) =>
  Schema.Union([
    Schema.TaggedStruct("Idle", {}),
    Schema.TaggedStruct("Loading", {}),
    Schema.TaggedStruct("Refreshing", { data }),
    Schema.TaggedStruct("Failure", { error }),
    Schema.TaggedStruct("Stale", { error, data }),
    Schema.TaggedStruct("Success", { data }),
  ]);

export const isIdle = <A, E>(self: AsyncData<A, E>): self is Idle => self._tag === "Idle";
export const isLoading = <A, E>(self: AsyncData<A, E>): self is Loading => self._tag === "Loading";
export const isRefreshing = <A, E>(self: AsyncData<A, E>): self is Refreshing<A> =>
  self._tag === "Refreshing";
export const isFailure = <A, E>(self: AsyncData<A, E>): self is Failure<E> =>
  self._tag === "Failure";
export const isStale = <A, E>(self: AsyncData<A, E>): self is Stale<A, E> => self._tag === "Stale";
export const isSuccess = <A, E>(self: AsyncData<A, E>): self is Success<A> =>
  self._tag === "Success";
export const isPending = <A, E>(self: AsyncData<A, E>): boolean =>
  self._tag === "Loading" || self._tag === "Refreshing";

/** The data, whichever of the three data-bearing states holds it. */
export const getData = <A, E>(self: AsyncData<A, E>): Option.Option<A> =>
  self._tag === "Success" || self._tag === "Refreshing" || self._tag === "Stale"
    ? Option.some(self.data)
    : Option.none();

/** The error, from `Failure` or `Stale`. */
export const getError = <A, E>(self: AsyncData<A, E>): Option.Option<E> =>
  self._tag === "Failure" || self._tag === "Stale" ? Option.some(self.error) : Option.none();

export const getOrElse: {
  <B>(onEmpty: () => B): <A, E>(self: AsyncData<A, E>) => A | B;
  <A, E, B>(self: AsyncData<A, E>, onEmpty: () => B): A | B;
} = dual(2, <A, E, B>(self: AsyncData<A, E>, onEmpty: () => B): A | B =>
  Option.getOrElse(getData(self), onEmpty),
);

/** Handle all six states, each with its payload. `onStale` gets both fields. */
export const match: {
  <A, E, R>(handlers: {
    readonly onIdle: () => R;
    readonly onLoading: () => R;
    readonly onRefreshing: (data: A) => R;
    readonly onFailure: (error: E) => R;
    readonly onStale: (stale: { readonly error: E; readonly data: A }) => R;
    readonly onSuccess: (data: A) => R;
  }): (self: AsyncData<A, E>) => R;
  <A, E, R>(
    self: AsyncData<A, E>,
    handlers: {
      readonly onIdle: () => R;
      readonly onLoading: () => R;
      readonly onRefreshing: (data: A) => R;
      readonly onFailure: (error: E) => R;
      readonly onStale: (stale: { readonly error: E; readonly data: A }) => R;
      readonly onSuccess: (data: A) => R;
    },
  ): R;
} = dual(
  2,
  <A, E, R>(
    self: AsyncData<A, E>,
    handlers: {
      readonly onIdle: () => R;
      readonly onLoading: () => R;
      readonly onRefreshing: (data: A) => R;
      readonly onFailure: (error: E) => R;
      readonly onStale: (stale: { readonly error: E; readonly data: A }) => R;
      readonly onSuccess: (data: A) => R;
    },
  ): R => {
    switch (self._tag) {
      case "Idle":
        return handlers.onIdle();
      case "Loading":
        return handlers.onLoading();
      case "Refreshing":
        return handlers.onRefreshing(self.data);
      case "Failure":
        return handlers.onFailure(self.error);
      case "Stale":
        return handlers.onStale({ error: self.error, data: self.data });
      case "Success":
        return handlers.onSuccess(self.data);
    }
  },
);

/**
 * Ask again: `Refreshing` keeps the last answer, `Loading` replaces a refusal,
 * and `None` says a read is already pending.
 */
export const revalidateOrLoad = <A, E>(self: AsyncData<A, E>): Option.Option<AsyncData<A, E>> => {
  switch (self._tag) {
    case "Idle":
    case "Failure":
      return Option.some(Loading());
    case "Loading":
    case "Refreshing":
      return Option.none();
    case "Stale":
    case "Success":
      return Option.some(Refreshing({ data: self.data }));
  }
};

/** Keep the answer on screen while it is renewed; `None` unless there is one. */
export const revalidate = <A, E>(self: AsyncData<A, E>): Option.Option<AsyncData<A, E>> =>
  self._tag === "Success" || self._tag === "Stale"
    ? Option.some(Refreshing({ data: self.data }))
    : Option.none();
