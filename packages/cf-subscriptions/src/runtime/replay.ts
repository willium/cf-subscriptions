import { errorMessage, nowIso, stableId, UserError } from "../core/util";
import { log } from "./env";
import { hydrate } from "./observations";
import { runSubscription } from "./process";
import type { Runtime } from "./runtime";
import { getSubscription, getVersion, getVersionByNumber, type ObservationRow, type ResolvedSource } from "./store";

export interface ReplayRow {
  id: string;
  subscription_id: string;
  subscription_version_id: string;
  from_ts: string | null;
  to_ts: string | null;
  dry_run: number;
  status: "queued" | "running" | "complete" | "failed";
  cursor: string | null;
  processed: number;
  summary: string | null;
  created_at: string;
  finished_at: string | null;
}

export interface ReplayRequest {
  readonly from?: string;
  readonly to?: string;
  /** Version number to replay with. Defaults to the active version. */
  readonly version?: number;
  readonly dryRun?: boolean;
}

export interface ReplaySummary {
  readonly observations: number;
  readonly missingContent: number;
  readonly outcomes: Record<string, number>;
  readonly tokens: number;
  /** Against what the subscription actually did with the same observations when they arrived. */
  readonly comparedToLive: { readonly newlyEmitted: number; readonly noLongerEmitted: number; readonly sameEmitted: number; readonly sameNotEmitted: number; readonly notSeenLive: number };
  /** Against observations labelled relevant or irrelevant, when there are any. */
  readonly evaluation?: { readonly labelled: number; readonly truePositives: number; readonly falsePositives: number; readonly falseNegatives: number; readonly trueNegatives: number; readonly precision: number | null; readonly recall: number | null };
}

const PAGE = 20;

/**
 * Starts a replay: retained observations, run again through a chosen version of a subscription.
 * A replay records runs and events of its own and delivers nothing. Deduplication and durable
 * state are kept in a scope private to the replay, so it neither sees nor disturbs live state.
 */
export async function createReplay(runtime: Runtime, subscriptionIdOrName: string, request: ReplayRequest): Promise<ReplayRow> {
  const db = runtime.env.DB;
  if (request.dryRun === false) throw new UserError("Replays are always dry runs: they record what would have been emitted and deliver nothing");
  const subscription = await getSubscription(db, subscriptionIdOrName);
  if (!subscription) throw new UserError(`No subscription "${subscriptionIdOrName}"`, 404);
  const version = request.version
    ? await getVersionByNumber(db, subscription.id, request.version)
    : subscription.active_version_id
      ? await getVersion(db, subscription.active_version_id)
      : null;
  if (!version) throw new UserError(`Subscription "${subscription.name}" has no version ${request.version ?? "(active)"}`);
  for (const bound of [request.from, request.to]) {
    if (bound !== undefined && Number.isNaN(Date.parse(bound))) throw new UserError(`Not a date: ${bound}`);
  }

  const now = nowIso();
  const id = await stableId("rpl", subscription.id, version.id, now, crypto.randomUUID());
  await db
    .prepare("INSERT INTO replays (id, subscription_id, subscription_version_id, from_ts, to_ts, dry_run, status, created_at) VALUES (?, ?, ?, ?, ?, 1, 'queued', ?)")
    .bind(id, subscription.id, version.id, request.from ? new Date(request.from).toISOString() : null, request.to ? new Date(request.to).toISOString() : null, now)
    .run();
  return (await getReplay(db, id))!;
}

export async function getReplay(db: D1Database, id: string): Promise<ReplayRow | null> {
  return db.prepare("SELECT * FROM replays WHERE id = ?").bind(id).first<ReplayRow>();
}

/** Processes the next page of a replay. Safe to repeat: runs are keyed by observation, version and replay. */
export async function replayPage(runtime: Runtime, replayId: string): Promise<{ done: boolean; processed: number }> {
  const db = runtime.env.DB;
  const replay = await getReplay(db, replayId);
  if (!replay) throw new Error(`No replay ${replayId}`);
  if (replay.status === "complete") return { done: true, processed: replay.processed };
  const [subscription, version] = await Promise.all([getSubscription(db, replay.subscription_id), getVersion(db, replay.subscription_version_id)]);
  if (!subscription || !version) throw new Error("The subscription or version being replayed no longer exists");

  const sourceIds = [...new Set((JSON.parse(version.sources) as Array<ResolvedSource>).map((s) => s.sourceId))];
  const [cursorAt, cursorId] = replay.cursor ? (JSON.parse(replay.cursor) as [string, string]) : ["", ""];
  const rows = await db
    .prepare(
      `SELECT * FROM observations
       WHERE source_id IN (${sourceIds.map(() => "?").join(",")})
         AND observed_at >= ? AND observed_at <= ?
         AND (observed_at > ? OR (observed_at = ? AND id > ?))
       ORDER BY observed_at, id LIMIT ?`,
    )
    .bind(...sourceIds, replay.from_ts ?? "", replay.to_ts ?? "9999", cursorAt, cursorAt, cursorId, PAGE)
    .all<ObservationRow>();

  for (const row of rows.results) {
    try {
      const observation = await hydrate(runtime.env, row);
      await runSubscription(runtime, subscription, version, observation, { replayId });
    } catch (error) {
      // Content past its retention cannot be replayed. Counted in the summary, not fatal.
      log("warn", "replay skipped an observation", { replayId, observationId: row.id, error: errorMessage(error) });
    }
  }

  const last = rows.results.at(-1);
  const processed = replay.processed + rows.results.length;
  await db
    .prepare("UPDATE replays SET status = 'running', processed = ?, cursor = ? WHERE id = ?")
    .bind(processed, last ? JSON.stringify([last.observed_at, last.id]) : replay.cursor, replayId)
    .run();
  return { done: rows.results.length < PAGE, processed };
}

export async function finishReplay(runtime: Runtime, replayId: string): Promise<ReplaySummary> {
  const db = runtime.env.DB;
  const replay = await getReplay(db, replayId);
  if (!replay) throw new Error(`No replay ${replayId}`);

  const outcomes = await db.prepare("SELECT status, COUNT(*) AS n, SUM(tokens) AS tokens FROM runs WHERE replay_id = ? GROUP BY status").bind(replayId).all<{ status: string; n: number; tokens: number | null }>();
  const ran = outcomes.results.reduce((sum, r) => sum + r.n, 0);

  // For each replayed observation: did the replay emit, and did the live subscription (any version) emit?
  const compared = await db
    .prepare(
      `SELECT r.status = 'emitted' AS replayed,
              (SELECT MAX(l.status = 'emitted') FROM runs l WHERE l.subscription_id = r.subscription_id AND l.observation_id = r.observation_id AND l.replay_id IS NULL) AS live,
              (SELECT relevant FROM labels b WHERE b.subscription_id = r.subscription_id AND b.observation_id = r.observation_id) AS relevant
       FROM runs r WHERE r.replay_id = ?`,
    )
    .bind(replayId)
    .all<{ replayed: number; live: number | null; relevant: number | null }>();

  const live = { newlyEmitted: 0, noLongerEmitted: 0, sameEmitted: 0, sameNotEmitted: 0, notSeenLive: 0 };
  const labels = { labelled: 0, truePositives: 0, falsePositives: 0, falseNegatives: 0, trueNegatives: 0 };
  for (const row of compared.results) {
    if (row.live === null) live.notSeenLive += 1;
    else if (row.replayed && row.live) live.sameEmitted += 1;
    else if (row.replayed) live.newlyEmitted += 1;
    else if (row.live) live.noLongerEmitted += 1;
    else live.sameNotEmitted += 1;

    if (row.relevant !== null) {
      labels.labelled += 1;
      if (row.replayed && row.relevant) labels.truePositives += 1;
      else if (row.replayed) labels.falsePositives += 1;
      else if (row.relevant) labels.falseNegatives += 1;
      else labels.trueNegatives += 1;
    }
  }
  const ratio = (a: number, b: number) => (a + b === 0 ? null : a / (a + b));

  const summary: ReplaySummary = {
    observations: replay.processed,
    missingContent: replay.processed - ran,
    outcomes: Object.fromEntries(outcomes.results.map((r) => [r.status, r.n])),
    tokens: outcomes.results.reduce((sum, r) => sum + (r.tokens ?? 0), 0),
    comparedToLive: live,
    evaluation:
      labels.labelled > 0
        ? { ...labels, precision: ratio(labels.truePositives, labels.falsePositives), recall: ratio(labels.truePositives, labels.falseNegatives) }
        : undefined,
  };

  // The replay's private scope has done its job.
  await runtime.env.SUBSCRIPTION.getByName(replay.subscription_id).clearScope(replayId);
  await db.batch([
    db.prepare("DELETE FROM dedupe WHERE subscription_id = ? AND scope = ?").bind(replay.subscription_id, replayId),
    db.prepare("UPDATE replays SET status = 'complete', summary = ?, finished_at = ? WHERE id = ?").bind(JSON.stringify(summary), nowIso(), replayId),
  ]);
  return summary;
}

/** Runs a whole replay in this invocation. The Workflow does the same thing a page per step. */
export async function runReplay(runtime: Runtime, replayId: string): Promise<ReplaySummary> {
  try {
    for (let page = 0; page < 10_000; page++) {
      if ((await replayPage(runtime, replayId)).done) break;
    }
    return await finishReplay(runtime, replayId);
  } catch (error) {
    await runtime.env.DB.prepare("UPDATE replays SET status = 'failed', summary = ?, finished_at = ? WHERE id = ?")
      .bind(JSON.stringify({ error: errorMessage(error) }), nowIso(), replayId)
      .run();
    throw error;
  }
}
