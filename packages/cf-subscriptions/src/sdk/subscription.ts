import { Effect, Schema, Stream } from "effect";
import type { DestinationSpec, Observation, Predicate, SubscriptionEvent } from "../core/types";
import { durationMs } from "../core/util";
import { type StepError, SubscriptionRuntime } from "./runtime";
import * as steps from "./steps";

/**
 * Code-defined subscriptions. A subscription is an Effect Stream from sources to whatever it emits, plus
 * where its events go. `Subscription.define` describes it; the Worker runs it.
 */

type AnyStream = Stream.Stream<any, any, any>;

function toJsonSchema(schema: Schema.Top): Readonly<Record<string, unknown>> {
  const document = Schema.toJsonSchemaDocument(schema);
  const defs = document.definitions && Object.keys(document.definitions).length > 0 ? { $defs: document.definitions } : {};
  return { ...(document.schema as Record<string, unknown>), ...defs };
}

export interface SubscriptionOptions<A> {
  /** Human-readable description, advertised over MCP `events/list`. */
  readonly description?: string;
  /** Optional Effect Schema describing the emitted event payload, advertised as `payloadSchema`. */
  readonly output?: Schema.Top;
  /** Sources piped through steps. Whatever comes out of the end is an event. */
  readonly stream: Stream.Stream<A, unknown, SubscriptionRuntime>;
  /** Existing Cloudflare products, or HTTP endpoints, that receive each event. */
  readonly destinations?: ReadonlyArray<DestinationSpec>;
  /**
   * Your own code, run for each event with retries like any other destination. Use it for
   * anything the built-in destinations do not cover, such as calling a larger model.
   */
  readonly onEvent?: (event: SubscriptionEvent<A>, env: any) => Effect.Effect<unknown, unknown, never> | Promise<unknown>;
}

export interface SubscriptionDefinition<A = unknown> extends SubscriptionOptions<A> {
  readonly _tag: "SubscriptionDefinition";
  readonly name: string;
  readonly payloadSchema?: Readonly<Record<string, unknown>>;
}

export interface SubscriptionTemplate<Config = any, A = unknown> {
  readonly _tag: "SubscriptionTemplate";
  readonly name: string;
  readonly description?: string;
  /** JSON Schema for `input`, advertised over MCP `events/list`. */
  readonly inputSchema: Readonly<Record<string, unknown>>;
  /** Optional JSON Schema for emitted event payloads, advertised over MCP `events/list`. */
  readonly payloadSchema?: Readonly<Record<string, unknown>>;
  /** Decodes and validates an instance's stored configuration. */
  readonly decode: (input: unknown) => Effect.Effect<Config, Schema.SchemaError>;
  readonly build: (config: Config) => Stream.Stream<A, unknown, SubscriptionRuntime>;
  readonly destinations?: (config: Config) => ReadonlyArray<DestinationSpec>;
  readonly onEvent?: SubscriptionOptions<A>["onEvent"];
}

function define<A>(name: string, options: SubscriptionOptions<A>): SubscriptionDefinition<A> {
  return {
    _tag: "SubscriptionDefinition",
    name,
    ...options,
    payloadSchema: options.output ? toJsonSchema(options.output) : undefined,
  };
}

/**
 * A subscription whose code is deployed once and instantiated many times with different configuration.
 * The template holds code; its instances hold data.
 */
function template<S extends Schema.Top & { readonly DecodingServices: never }, A>(
  name: string,
  options: {
    readonly description?: string;
    readonly input: S;
    readonly output?: Schema.Top;
    readonly build: (config: S["Type"]) => Stream.Stream<A, unknown, SubscriptionRuntime>;
    readonly destinations?: (config: S["Type"]) => ReadonlyArray<DestinationSpec>;
    readonly onEvent?: SubscriptionOptions<A>["onEvent"];
  },
): SubscriptionTemplate<S["Type"], A> {
  return {
    _tag: "SubscriptionTemplate",
    name,
    description: options.description,
    inputSchema: toJsonSchema(options.input),
    payloadSchema: options.output ? toJsonSchema(options.output) : undefined,
    decode: Schema.decodeUnknownEffect(options.input) as (input: unknown) => Effect.Effect<S["Type"], Schema.SchemaError>,
    build: options.build,
    destinations: options.destinations,
    onEvent: options.onEvent,
  };
}

/**
 * Declares how long the observations behind this subscription are kept. Observations are always
 * persisted on arrival; this sets the retention the platform enforces.
 */
function persist(options: { readonly retention: string | number }) {
  const retentionDays = Math.max(1, Math.round(durationMs(options.retention) / 86_400_000));
  return <S extends AnyStream>(self: S): S =>
    Stream.unwrap(
      Effect.gen(function* () {
        const runtime = yield* SubscriptionRuntime;
        runtime.declare({ retentionDays });
        return self;
      }),
    ) as unknown as S;
}

/** Drops elements this subscription has already seen. With `semantic`, also ones that mean the same thing. */
function deduplicate<A = unknown>(options?: steps.DeduplicateOptions<A>) {
  return <E, R>(self: Stream.Stream<A, E, R>): Stream.Stream<A, E | StepError, R | SubscriptionRuntime> =>
    self.pipe(Stream.filterEffect(steps.deduplicate<A>(options)));
}

/** Keeps elements meeting a condition written as data. Shows up in the run trace. */
function where<A = unknown>(predicate: Predicate, label?: string) {
  return <E, R>(self: Stream.Stream<A, E, R>): Stream.Stream<A, E | StepError, R | SubscriptionRuntime> =>
    self.pipe(Stream.filterEffect(steps.where(predicate, label)));
}

/** A fold whose state survives between runs. Emits the new state for each element. */
function scan<A, S>(options: steps.ScanOptions<A, S>) {
  return <E, R>(self: Stream.Stream<A, E, R>): Stream.Stream<S, E | StepError, R | SubscriptionRuntime> =>
    self.pipe(Stream.mapEffect(steps.scan(options)));
}

/** Passes an element only when its value differs from the last one seen for the same key. */
function changed<A>(options: steps.ChangedOptions<A>) {
  return <E, R>(self: Stream.Stream<A, E, R>): Stream.Stream<A, E | StepError, R | SubscriptionRuntime> =>
    self.pipe(Stream.filterEffect(steps.changed(options)));
}

/** Pairs each element with how many were seen for its key within a sliding window. */
function count<A>(options: Omit<steps.CountOptions<A>, "withinMs"> & { readonly within: string | number }) {
  const withinMs = durationMs(options.within);
  return <E, R>(self: Stream.Stream<A, E, R>): Stream.Stream<{ readonly value: A; readonly count: number }, E | StepError, R | SubscriptionRuntime> =>
    self.pipe(
      Stream.mapEffect((value: A) =>
        steps.count<A>({ ...options, withinMs })(value).pipe(Effect.map((n) => ({ value, count: n }))),
      ),
    );
}

/** The observation the current run is processing, for steps that have moved on to derived values. */
const observation: Effect.Effect<Observation, StepError, SubscriptionRuntime> = Effect.gen(function* () {
  const runtime = yield* SubscriptionRuntime;
  if (!runtime.run) return yield* Effect.die("Subscription.observation was read outside a run");
  return runtime.run.observation;
});

export const Subscription = {
  define,
  template,
  persist,
  deduplicate,
  where,
  scan,
  changed,
  count,
  observation,
  /** Names an ordinary function so it appears in the run trace: `Stream.filterEffect(Subscription.step("affects-us", fn))`. */
  step: steps.named,
};
