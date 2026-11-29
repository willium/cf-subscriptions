import type { DeliveryStatus, DestinationSpec, ObservationEnvelope, RunStatus, SourceDecl, StepTrace } from "../core/types";
import { nowIso } from "../core/util";

/** D1 access. Plain functions over the binding; every write that can repeat is keyed by a stable id. */

export interface SourceRow {
  id: string;
  type: string;
  config: string;
  interval_ms: number | null;
  status: string;
  last_checked_at: string | null;
  last_observed_at: string | null;
  last_error: string | null;
  consecutive_failures: number;
  created_at: string;
}

export interface WatchRow {
  id: string;
  name: string;
  kind: "plan" | "code" | "template";
  active_version_id: string | null;
  status: "active" | "paused";
  retention_days: number;
  created_at: string;
  updated_at: string;
}

export interface VersionRow {
  id: string;
  watch_id: string;
  version: number;
  plan: string | null;
  handler_ref: string | null;
  template_input: string | null;
  sources: string;
  steps: string;
  definition_hash: string;
  created_at: string;
}

/** A declared source as stored on a version: the declaration plus the ids derived from it. */
export interface ResolvedSource extends SourceDecl {
  readonly sourceId: string;
  /** Identifies this declaration (source and match together) within the watch. */
  readonly key: string;
}

export interface ObservationRow {
  id: string;
  source_id: string;
  item_key: string;
  observed_at: string;
  published_at: string | null;
  content_type: string;
  content_hash: string;
  r2_key: string;
  url: string | null;
  previous_id: string | null;
  size: number;
  metadata: string;
}

export interface RunRow {
  id: string;
  observation_id: string;
  watch_id: string;
  watch_version_id: string;
  replay_id: string | null;
  status: RunStatus;
  reason: string | null;
  steps: string;
  error: string | null;
  attempts: number;
  tokens: number;
  started_at: string;
  finished_at: string | null;
  duration_ms: number | null;
}

export interface EventRow {
  seq: number;
  id: string;
  watch_id: string;
  watch_version_id: string;
  watch_version: number;
  run_id: string;
  replay_id: string | null;
  created_at: string;
  data: string;
  decision: string | null;
}

export interface DestinationRow {
  id: string;
  watch_id: string;
  type: DestinationSpec["type"];
  config: string;
  origin: "api" | "code";
  status: "active" | "paused";
  created_at: string;
}

export interface DeliveryRow {
  id: string;
  event_id: string;
  destination_id: string;
  watch_id: string;
  status: DeliveryStatus;
  attempts: number;
  next_attempt_at: string | null;
  last_error: string | null;
  last_status: number | null;
  result: string | null;
  created_at: string;
  updated_at: string;
  delivered_at: string | null;
}

export function envelope(row: ObservationRow): ObservationEnvelope {
  return {
    id: row.id,
    sourceId: row.source_id,
    observedAt: row.observed_at,
    publishedAt: row.published_at ?? undefined,
    contentType: row.content_type,
    contentRef: row.r2_key,
    contentHash: row.content_hash,
    url: row.url ?? undefined,
    previousId: row.previous_id ?? undefined,
    metadata: JSON.parse(row.metadata) as Record<string, unknown>,
  };
}

export interface Subscription {
  readonly watch: WatchRow;
  readonly version: VersionRow;
  readonly state: Record<string, unknown>;
}

/** Every active watch consuming a source, with its active version. One indexed query. */
export async function subscriptions(db: D1Database, sourceId: string): Promise<Array<Subscription>> {
  const result = await db
    .prepare(
      `SELECT w.id AS w_id, w.name AS w_name, w.kind AS w_kind, w.active_version_id AS w_active_version_id,
              w.status AS w_status, w.retention_days AS w_retention_days, w.created_at AS w_created_at,
              w.updated_at AS w_updated_at, ws.state AS ws_state, v.*
       FROM watch_sources ws
       JOIN watches w ON w.id = ws.watch_id AND w.status = 'active'
       JOIN watch_versions v ON v.id = w.active_version_id
       WHERE ws.source_id = ?`,
    )
    .bind(sourceId)
    .all<Record<string, unknown>>();
  return result.results.map((r) => ({
    watch: {
      id: r.w_id,
      name: r.w_name,
      kind: r.w_kind,
      active_version_id: r.w_active_version_id,
      status: r.w_status,
      retention_days: r.w_retention_days,
      created_at: r.w_created_at,
      updated_at: r.w_updated_at,
    } as WatchRow,
    version: {
      id: r.id,
      watch_id: r.watch_id,
      version: r.version,
      plan: r.plan,
      handler_ref: r.handler_ref,
      template_input: r.template_input,
      sources: r.sources,
      steps: r.steps,
      definition_hash: r.definition_hash,
      created_at: r.created_at,
    } as VersionRow,
    state: r.ws_state ? (JSON.parse(r.ws_state as string) as Record<string, unknown>) : {},
  }));
}

export async function getWatch(db: D1Database, idOrName: string): Promise<WatchRow | null> {
  return db.prepare("SELECT * FROM watches WHERE id = ?1 OR name = ?1").bind(idOrName).first<WatchRow>();
}

export async function getVersion(db: D1Database, id: string): Promise<VersionRow | null> {
  return db.prepare("SELECT * FROM watch_versions WHERE id = ?").bind(id).first<VersionRow>();
}

export async function getVersionByNumber(db: D1Database, watchId: string, version: number): Promise<VersionRow | null> {
  return db
    .prepare("SELECT * FROM watch_versions WHERE watch_id = ? AND version = ?")
    .bind(watchId, version)
    .first<VersionRow>();
}

export async function getObservation(db: D1Database, id: string): Promise<ObservationRow | null> {
  return db.prepare("SELECT * FROM observations WHERE id = ?").bind(id).first<ObservationRow>();
}

/**
 * Claims a run for this attempt. Returns the checkpoints of an earlier attempt, or null when the
 * run already finished and must not be repeated.
 */
export async function claimRun(
  db: D1Database,
  run: { id: string; observationId: string; watchId: string; versionId: string; replayId: string | undefined },
): Promise<{ checkpoints: Array<StepTrace>; attempts: number } | null> {
  const [, existing] = await db.batch<RunRow>([
    db
      .prepare(
        `INSERT INTO runs (id, observation_id, watch_id, watch_version_id, replay_id, status, started_at)
         VALUES (?, ?, ?, ?, ?, 'running', ?) ON CONFLICT (id) DO NOTHING`,
      )
      .bind(run.id, run.observationId, run.watchId, run.versionId, run.replayId ?? null, nowIso()),
    db.prepare("SELECT * FROM runs WHERE id = ?").bind(run.id),
  ]);
  const row = existing!.results[0]!;
  // Finished one way or another: emitted, filtered and invalid are all final.
  if (row.status !== "running" && row.status !== "failed") return null;
  await db.prepare("UPDATE runs SET status = 'running', attempts = attempts + 1 WHERE id = ?").bind(run.id).run();
  return { checkpoints: JSON.parse(row.steps) as Array<StepTrace>, attempts: row.attempts + 1 };
}

export function finishRunStatement(
  db: D1Database,
  run: {
    id: string;
    status: RunStatus;
    reason?: string;
    error?: string;
    steps: ReadonlyArray<StepTrace>;
    tokens: number;
    durationMs: number;
  },
): D1PreparedStatement {
  return db
    .prepare(
      `UPDATE runs SET status = ?, reason = ?, error = ?, steps = ?, tokens = ?, finished_at = ?, duration_ms = ?
       WHERE id = ?`,
    )
    .bind(
      run.status,
      run.reason ?? null,
      run.error ?? null,
      JSON.stringify(run.steps),
      run.tokens,
      nowIso(),
      run.durationMs,
      run.id,
    );
}

/** Returns the run that owns a deduplication key: this one if it claimed it, otherwise an earlier one. */
export async function claimKey(db: D1Database, watchId: string, scope: string, key: string, runId: string): Promise<string> {
  const [, owner] = await db.batch<{ run_id: string }>([
    db
      .prepare("INSERT INTO dedupe (watch_id, scope, key, run_id, created_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING")
      .bind(watchId, scope, key, runId, nowIso()),
    db.prepare("SELECT run_id FROM dedupe WHERE watch_id = ? AND scope = ? AND key = ?").bind(watchId, scope, key),
  ]);
  return owner?.results[0]?.run_id ?? runId;
}

/** Records that an observation describes the same thing as whatever another run emitted. */
export async function linkObservation(db: D1Database, ownerRunId: string, observationId: string): Promise<void> {
  await db
    .prepare("INSERT INTO run_links (run_id, observation_id, added_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING")
    .bind(ownerRunId, observationId, nowIso())
    .run();
}

export async function cacheGet<T>(db: D1Database, key: string): Promise<T | undefined> {
  const row = await db.prepare("SELECT output FROM step_cache WHERE key = ?").bind(key).first<{ output: string }>();
  return row ? (JSON.parse(row.output) as T) : undefined;
}

export async function cachePut(db: D1Database, key: string, output: unknown): Promise<void> {
  await db
    .prepare("INSERT INTO step_cache (key, output, created_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING")
    .bind(key, JSON.stringify(output), nowIso())
    .run();
}

/** The observations behind an event: the one that produced it, plus any later found to corroborate it. */
export async function eventObservationIds(db: D1Database, eventId: string, runId: string): Promise<Array<string>> {
  const rows = await db
    .prepare(
      `SELECT observation_id FROM event_observations WHERE event_id = ?
       UNION SELECT observation_id FROM run_links WHERE run_id = ?`,
    )
    .bind(eventId, runId)
    .all<{ observation_id: string }>();
  return rows.results.map((r) => r.observation_id);
}
