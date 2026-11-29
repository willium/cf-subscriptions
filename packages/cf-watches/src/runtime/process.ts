import { Cause, Effect, Exit, Stream } from "effect";
import type { Observation, RunStatus, StepTrace, WatchEvent } from "../core/types";
import { errorMessage, nowIso, stableId } from "../core/util";
import { isObservation, type RunScope, StepInvalid, WatchRuntime } from "../sdk/runtime";
import { attemptDelivery } from "./deliver";
import { log } from "./env";
import { applyMatch, hydrate } from "./observations";
import { streamFor } from "./registry";
import { durableState, type Runtime } from "./runtime";
import { toEvent } from "./watch-object";
import {
  claimRun,
  finishRunStatement,
  getObservation,
  type DestinationRow,
  type EventRow,
  type ResolvedSource,
  subscriptions,
  type VersionRow,
  type WatchRow,
} from "./store";

/** How many watches process the same observation at once. */
const CONCURRENCY = 6;
const MAX_EVENT_TEXT = 32_000;

export interface RunOutcome {
  readonly runId: string;
  readonly status: RunStatus | "skipped";
  readonly events: ReadonlyArray<WatchEvent>;
  readonly error?: string;
}

/**
 * Takes one observation through every watch that consumes its source.
 * Throws if any watch failed in a way worth retrying; the queue redelivers, and watches that
 * already finished are skipped on the next attempt because their runs are recorded.
 */
export async function processObservation(runtime: Runtime, observationId: string): Promise<ReadonlyArray<RunOutcome>> {
  const row = await getObservation(runtime.env.DB, observationId);
  if (!row) return [];
  const subs = await subscriptions(runtime.env.DB, row.source_id);
  if (subs.length === 0) return [];

  const observation = await hydrate(runtime.env, row);
  const outcomes = await mapLimit(subs, CONCURRENCY, (sub) =>
    runWatch(runtime, sub.watch, sub.version, observation, { state: sub.state }).catch(
      (error): RunOutcome => ({ runId: "", status: "failed", events: [], error: errorMessage(error) }),
    ),
  );
  const failed = outcomes.filter((o) => o.status === "failed");
  if (failed.length > 0) throw new Error(`${failed.length} of ${outcomes.length} watches failed: ${failed[0]!.error}`);
  return outcomes;
}

export interface RunOptions {
  /** Per-subscription state: what each selector last matched. */
  readonly state?: Record<string, unknown>;
  /** Set for replays. Runs and events are recorded under the replay and nothing is delivered. */
  readonly replayId?: string;
}

/** One observation through one watch version: match, run the stream, record what came out. */
export async function runWatch(
  runtime: Runtime,
  watch: WatchRow,
  version: VersionRow,
  observation: Observation,
  options: RunOptions = {},
): Promise<RunOutcome> {
  const { env } = runtime;
  const db = env.DB;
  const started = Date.now();
  const dryRun = options.replayId !== undefined;
  const scope = options.replayId ?? "live";
  const runId = await stableId("run", observation.id, version.id, options.replayId);

  const claim = await claimRun(db, {
    id: runId,
    observationId: observation.id,
    watchId: watch.id,
    versionId: version.id,
    replayId: options.replayId,
  });
  if (!claim) return { runId, status: "skipped", events: [] };

  const finish = async (status: RunStatus, trace: ReadonlyArray<StepTrace>, extra: { reason?: string; error?: string; tokens?: number } = {}) => {
    meter(runtime, watch, scope, status, Date.now() - started, extra.tokens ?? 0, 0);
    await finishRunStatement(db, { id: runId, status, steps: trace, tokens: extra.tokens ?? 0, durationMs: Date.now() - started, ...extra }).run();
    return { runId, status, events: [], error: extra.error } satisfies RunOutcome;
  };

  // Step 0 of every run: the conditions this watch placed on the source. Cheap, and before any model.
  const declared = (JSON.parse(version.sources) as Array<ResolvedSource>).filter((s) => s.sourceId === observation.sourceId);
  const matchStarted = Date.now();
  const matched = new Set<string>();
  let seen = observation;
  let reason = "this version does not consume the source";
  let selection: { key: string; hash: string } | undefined;
  for (const source of declared) {
    const result = await applyMatch(observation, source.match);
    if (!result.matched) {
      reason = result.reason ?? "not matched";
      continue;
    }
    if (matched.size === 0) {
      seen = result.observation;
      if (result.selectionHash) selection = { key: source.key, hash: result.selectionHash };
    }
    matched.add(source.key);
  }
  const selections = (options.state?.selections as Record<string, string> | undefined) ?? {};
  if (matched.size > 0 && selection && selections[selection.key] === selection.hash) {
    matched.clear();
    reason = "the selected part of the page did not change";
  }
  const matchTrace: StepTrace = {
    index: 0,
    kind: "match",
    label: "match",
    outcome: matched.size > 0 ? "passed" : "dropped",
    ms: Date.now() - matchStarted,
    detail: matched.size > 0 ? undefined : { reason },
  };
  if (matched.size === 0) return finish("filtered", [matchTrace], { reason });
  if (selection && !dryRun) {
    await db
      .prepare("UPDATE watch_sources SET state = ? WHERE watch_id = ? AND source_id = ?")
      .bind(JSON.stringify({ ...options.state, selections: { ...selections, [selection.key]: selection.hash } }), watch.id, observation.sourceId)
      .run();
  }

  const run: RunScope = {
    env,
    observation: seen,
    watchId: watch.id,
    watchName: watch.name,
    watchVersionId: version.id,
    watchVersion: version.version,
    runId,
    scope,
    dryRun,
    trace: [matchTrace],
    checkpoints: claim.checkpoints,
    decision: undefined,
    tokens: 0,
    ai: runtime.ai,
    vectors: runtime.vectors,
    state: durableState(env, watch.id),
    operators: runtime.registry.operators,
    fetch: runtime.fetch,
  };

  let emitted = false;
  const exit = await Effect.runPromiseExit(
    Effect.gen(function* () {
      const stream = yield* Effect.promise(() => streamFor(runtime.registry, version));
      return yield* Stream.runCollect(stream);
    }).pipe(
      Effect.provideService(WatchRuntime, {
        run,
        declare: () => undefined,
        // Each declaration that matched contributes the observation, once in total.
        feed: (decls) => {
          if (emitted) return [];
          const mine = declared.filter((d) => decls.some((decl) => sameDeclaration(decl, d)));
          if (!mine.some((d) => matched.has(d.key))) return [];
          emitted = true;
          return [seen];
        },
      }),
    ) as Effect.Effect<ReadonlyArray<unknown>, unknown, never>,
  );

  if (Exit.isFailure(exit)) {
    const error = Cause.squash(exit.cause);
    if (error instanceof StepInvalid) {
      return finish("invalid", run.trace, { reason: error.message, error: `${error.label}: ${error.message}`, tokens: run.tokens });
    }
    log("warn", "watch run failed", { watch: watch.name, runId, error: errorMessage(error) });
    return finish("failed", run.trace, { error: errorMessage(error), tokens: run.tokens });
  }

  const outputs = exit.value;
  if (outputs.length === 0) {
    const dropped = [...run.trace].reverse().find((t) => t.outcome === "dropped");
    const why = (dropped?.detail as { reason?: string } | undefined)?.reason;
    // Dropped as a duplicate: the earlier event has gained this observation as evidence.
    const duplicateOf = (dropped?.detail as { duplicateOf?: string } | undefined)?.duplicateOf;
    if (duplicateOf && !dryRun) await announceUpdate(runtime, watch.id, duplicateOf);
    return finish("filtered", run.trace, { reason: dropped ? `${dropped.label}: ${why ?? "dropped"}` : "nothing emitted", tokens: run.tokens });
  }

  // Events, their provenance, their deliveries and the run's result are written together.
  const now = nowIso();
  const destinations = dryRun
    ? []
    : (await db.prepare("SELECT * FROM destinations WHERE watch_id = ? AND status = 'active'").bind(watch.id).all<DestinationRow>()).results;
  const events: Array<WatchEvent> = [];
  const deliveryIds: Array<string> = [];
  const statements: Array<D1PreparedStatement> = [];
  for (const [index, output] of outputs.entries()) {
    const event: WatchEvent = {
      id: await stableId("evt", runId, index),
      watchId: watch.id,
      watchVersion: version.version,
      createdAt: now,
      observationIds: [observation.id],
      data: eventData(output),
      decision: run.decision,
    };
    events.push(event);
    statements.push(
      db
        .prepare(
          `INSERT INTO events (id, watch_id, watch_version_id, watch_version, run_id, replay_id, created_at, data, decision)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING`,
        )
        .bind(event.id, watch.id, version.id, version.version, runId, options.replayId ?? null, now, JSON.stringify(event.data), event.decision ? JSON.stringify(event.decision) : null),
      db
        .prepare("INSERT INTO event_observations (event_id, observation_id, added_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING")
        .bind(event.id, observation.id, now),
    );
    for (const destination of destinations) {
      const deliveryId = await stableId("dlv", event.id, destination.id);
      deliveryIds.push(deliveryId);
      statements.push(
        db
          .prepare(
            `INSERT INTO deliveries (id, event_id, destination_id, watch_id, status, next_attempt_at, created_at, updated_at)
             VALUES (?, ?, ?, ?, 'pending', ?, ?, ?) ON CONFLICT (id) DO NOTHING`,
          )
          .bind(deliveryId, event.id, destination.id, watch.id, now, now, now),
      );
    }
  }
  statements.push(finishRunStatement(db, { id: runId, status: "emitted", steps: run.trace, tokens: run.tokens, durationMs: Date.now() - started }));
  await db.batch(statements);
  meter(runtime, watch, scope, "emitted", Date.now() - started, run.tokens, events.length);

  if (!dryRun) {
    // First attempt straight away, each destination on its own. A failure here is recorded on the
    // delivery and queued for retry; it never fails the run or holds up another destination.
    await Promise.all([
      ...deliveryIds.map((id) => attemptDelivery(runtime, id).catch((error) => log("error", "delivery attempt crashed", { deliveryId: id, error: errorMessage(error) }))),
      publish(runtime, watch.id, events),
    ]);
  }
  return { runId, status: "emitted", events };
}

/**
 * One Analytics Engine data point per run: what it cost and how it ended, by watch. D1 holds
 * the detail of recent runs; this is the long-lived, cheap-to-aggregate record behind usage
 * and cost reporting.
 */
function meter(runtime: Runtime, watch: WatchRow, scope: string, status: RunStatus, ms: number, tokens: number, events: number): void {
  try {
    runtime.env.METRICS?.writeDataPoint({
      indexes: [watch.id],
      blobs: [watch.name, status, scope === "live" ? "live" : "replay"],
      doubles: [ms, tokens, events],
    });
  } catch {
    // Metering never gets in the way of a run.
  }
}

async function publish(runtime: Runtime, watchId: string, events: ReadonlyArray<WatchEvent>): Promise<void> {
  try {
    const rows = await runtime.env.DB.prepare(`SELECT id, seq FROM events WHERE id IN (${events.map(() => "?").join(",")})`)
      .bind(...events.map((e) => e.id))
      .all<{ id: string; seq: number }>();
    const seq = new Map(rows.results.map((r) => [r.id, r.seq]));
    const object = runtime.env.WATCH.getByName(watchId);
    for (const event of events) await object.publish({ type: "event", seq: seq.get(event.id) ?? 0, event });
  } catch (error) {
    // Live subscribers catch up from D1 by cursor, so a missed push is a delay, not a loss.
    log("warn", "live publish failed", { watchId, error: errorMessage(error) });
  }
}

/** Tells live subscribers that an event they already have now rests on more evidence. It is not redelivered. */
async function announceUpdate(runtime: Runtime, watchId: string, ownerRunId: string): Promise<void> {
  try {
    const rows = await runtime.env.DB.prepare("SELECT * FROM events WHERE run_id = ? AND replay_id IS NULL").bind(ownerRunId).all<EventRow>();
    const object = runtime.env.WATCH.getByName(watchId);
    for (const row of rows.results) await object.publish({ type: "event.updated", seq: row.seq, event: await toEvent(runtime.env.DB, row) });
  } catch (error) {
    log("warn", "live update failed", { watchId, error: errorMessage(error) });
  }
}

function sameDeclaration(a: { spec: ResolvedSource["spec"]; match?: unknown }, b: ResolvedSource): boolean {
  return a.spec.type === b.spec.type && JSON.stringify(a.spec.config) === JSON.stringify(b.spec.config) && JSON.stringify(a.match ?? null) === JSON.stringify(b.match ?? null);
}

/**
 * What goes on an event. A watch that passes observations straight through emits a compact form
 * of them: the text and the parsed content, without the raw markup, which stays in R2.
 */
function eventData(output: unknown): unknown {
  if (!isObservation(output)) return output;
  let data = output.data;
  if (data && typeof data === "object" && !Array.isArray(data)) {
    const { html: _html, ...rest } = data as Record<string, unknown>;
    data = rest;
  }
  if (typeof data === "string" || JSON.stringify(data ?? null).length > MAX_EVENT_TEXT) data = undefined;
  return {
    url: output.url,
    publishedAt: output.publishedAt,
    contentType: output.contentType,
    metadata: output.metadata,
    text: output.text.slice(0, MAX_EVENT_TEXT),
    data,
  };
}

async function mapLimit<A, B>(items: ReadonlyArray<A>, limit: number, fn: (item: A) => Promise<B>): Promise<Array<B>> {
  const results = new Array<B>(items.length);
  let next = 0;
  await Promise.all(
    Array.from({ length: Math.min(limit, items.length) }, async () => {
      while (next < items.length) {
        const index = next++;
        results[index] = await fn(items[index]!);
      }
    }),
  );
  return results;
}
