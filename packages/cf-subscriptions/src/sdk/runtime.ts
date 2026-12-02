import { Context, Data, Effect } from "effect";
import type { Decision, Observation, SourceDecl, StepTrace } from "../core/types";
import { errorMessage, summarize } from "../core/util";
import type { SubscriptionsEnv } from "../runtime/env";

/**
 * What a subscription's stream runs against.
 *
 * A subscription's stream is never left running. The runtime runs it in two ways:
 *
 * - once with no observation, to learn which sources it declares (`run` is undefined and
 *   every source stream is empty, so no step executes);
 * - once per observation, with that observation as the only element.
 *
 * One observation per run is what gives every event exact provenance and every run a stable
 * identity under at-least-once delivery. It is also why in-memory stream state (`Stream.scan`,
 * `Stream.groupedWithin`) does not carry between observations; `Subscription.scan` and friends keep
 * their state in a Durable Object instead.
 */
export interface SubscriptionRuntimeShape {
  /** Called by each source stream. Returns the observations that source contributes to this run. */
  readonly feed: (decls: ReadonlyArray<SourceDecl>) => ReadonlyArray<Observation>;
  /** Called by operators that carry configuration the platform needs to know before any run. */
  readonly declare: (declaration: { readonly retentionDays?: number }) => void;
  readonly run: RunScope | undefined;
}

export class SubscriptionRuntime extends Context.Service<SubscriptionRuntime, SubscriptionRuntimeShape>()("cf-subscriptions/SubscriptionRuntime") {}

/** Everything a step can see about the run it is part of. */
export interface RunScope {
  readonly env: SubscriptionsEnv;
  readonly observation: Observation;
  readonly subscriptionId: string;
  readonly subscriptionName: string;
  readonly subscriptionVersionId: string;
  readonly subscriptionVersion: number;
  readonly runId: string;
  /** "live", or the replay this run belongs to. Deduplication and durable state are kept per scope. */
  readonly scope: string;
  /** True in replays: nothing is delivered and nothing outside the scope is written. */
  readonly dryRun: boolean;
  readonly trace: Array<StepTrace>;
  /** Steps already completed by an earlier attempt of this run, by index. */
  readonly checkpoints: ReadonlyArray<StepTrace>;
  decision: Decision | undefined;
  tokens: number;
  /** Runs a Workers AI model. */
  readonly ai: (model: string, input: Record<string, unknown>) => Promise<unknown>;
  readonly vectors: VectorIndex | undefined;
  readonly state: DurableState;
  readonly operators: Readonly<Record<string, RegisteredOperator>>;
  readonly fetch: typeof fetch;
}

/**
 * Per-subscription state that survives between runs, held in the subscription's Durable Object.
 * Writes are compare-and-swap, so the function that computes the next value stays in the Worker.
 */
export interface DurableState {
  read(key: string): Promise<StateEntry | undefined>;
  /** Returns false when another run wrote first; the caller re-reads and tries again. */
  write(key: string, next: { value: unknown; expectVersion: number; runId: string; output: unknown }): Promise<boolean>;
}

export interface StateEntry {
  readonly value: unknown;
  readonly version: number;
  /** The last run to write, and what its step emitted, so a retried run does not apply twice. */
  readonly runId: string;
  readonly output: unknown;
}

/** The slice of Vectorize that semantic deduplication needs. */
export interface VectorIndex {
  query(
    vector: ReadonlyArray<number>,
    options: { topK: number; namespace: string },
  ): Promise<ReadonlyArray<{ id: string; score: number }>>;
  insert(vector: ReadonlyArray<number>, options: { id: string; namespace: string }): Promise<void>;
}

/** A custom function deployed with the Worker and referenced from plans by name. */
export type RegisteredOperator = (
  input: unknown,
  context: { readonly observation: Observation; readonly env: SubscriptionsEnv },
) => Effect.Effect<unknown, unknown, never> | Promise<unknown> | unknown;

/** A model returned something unusable. The run ends as "invalid", which is not a decision not to emit. */
export class StepInvalid extends Data.TaggedError("StepInvalid")<{ readonly label: string; readonly message: string }> {}

/** A step could not run. The run ends as "failed" and is retried. */
export class StepFailed extends Data.TaggedError("StepFailed")<{ readonly label: string; readonly message: string }> {}

/** Raised when a step is used outside a run, which only happens if user code runs it by hand. */
export class NotInRun extends Data.TaggedError("NotInRun")<{ readonly message: string }> {}

export type StepError = StepInvalid | StepFailed | NotInRun;

export interface StepResult<A> {
  /** Whether the element continues. A false here is a legitimate decision, not an error. */
  readonly pass: boolean;
  readonly value: A;
  readonly reason?: string;
  readonly detail?: unknown;
  readonly cached?: boolean;
  readonly tokens?: number;
}

/**
 * Wraps the body of a step so that it is timed, recorded in the run's trace, and skipped when an
 * earlier attempt of the same run already completed it.
 */
export function step<A>(
  kind: string,
  label: string,
  body: (run: RunScope) => Promise<StepResult<A>>,
): Effect.Effect<StepResult<A>, StepError, SubscriptionRuntime> {
  return Effect.gen(function* () {
    const runtime = yield* SubscriptionRuntime;
    const run = runtime.run;
    if (!run) return yield* new NotInRun({ message: `${label} ran outside a subscription run` });

    const index = run.trace.length;
    const checkpoint = run.checkpoints[index];
    if (
      checkpoint &&
      checkpoint.kind === kind &&
      checkpoint.label === label &&
      checkpoint.outcome === "passed" &&
      !isTruncated(checkpoint.output)
    ) {
      run.trace.push({ ...checkpoint, cached: true, ms: 0 });
      const saved = checkpoint.detail as { decision?: Decision } | undefined;
      if (saved?.decision) run.decision = saved.decision;
      return { pass: true, value: checkpoint.output as A, cached: true };
    }

    const started = Date.now();
    const result = yield* Effect.tryPromise({
      try: () => body(run),
      catch: (error) => error,
    }).pipe(
      Effect.catch((error) => {
        const invalid = error instanceof StepInvalid;
        run.trace.push({
          index,
          kind,
          label,
          outcome: invalid ? "invalid" : "failed",
          ms: Date.now() - started,
          detail: { error: errorMessage(error) },
        });
        return Effect.fail(invalid ? error : new StepFailed({ label, message: errorMessage(error) }));
      }),
    );

    run.tokens += result.tokens ?? 0;
    run.trace.push({
      index,
      kind,
      label,
      outcome: result.pass ? "passed" : "dropped",
      ms: Date.now() - started,
      cached: result.cached,
      tokens: result.tokens,
      detail: result.reason ? { reason: result.reason, ...(result.detail as object | undefined) } : result.detail,
      output: result.pass ? summarize(result.value, 16_000) : undefined,
    });
    return result;
  });
}

function isTruncated(output: unknown): boolean {
  return typeof output === "object" && output !== null && (output as { truncated?: unknown }).truncated === true;
}

/** The text a model should read for a value: an observation's text, a string as is, anything else as JSON. */
export function stateOf(input: unknown): string {
  if (typeof input === "string") return input;
  if (isObservation(input)) return input.text;
  return JSON.stringify(input);
}

export function isObservation(value: unknown): value is Observation {
  return (
    typeof value === "object" &&
    value !== null &&
    typeof (value as Observation).contentHash === "string" &&
    typeof (value as Observation).sourceId === "string"
  );
}
