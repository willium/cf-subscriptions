import { DurableObject } from "cloudflare:workers";
import type { SourceType } from "../core/types";
import { backoffMs, errorMessage, nowIso } from "../core/util";
import { log, type SubscriptionsEnv } from "./env";
import { type NewObservation, recordObservation } from "./observations";
import { type Candidate, type HttpCursor, poll, PollError } from "./poll";

export interface SourceConfig {
  readonly sourceId: string;
  readonly type: SourceType;
  readonly config: Record<string, unknown>;
  /** The fastest cadence any active subscription asked for. */
  readonly intervalMs: number;
  /** How many existing items to emit the first time an item source is polled. */
  readonly backfill: number;
}

interface State extends SourceConfig {
  cursor: HttpCursor;
  /** Fingerprint and observation id of the last version of a whole-document source. */
  document?: { fingerprint: string; observationId: string };
  initialized: boolean;
  failures: number;
  lastError?: string;
  lastCheckedAt?: string;
  lastChangedAt?: string;
  /** When health was last written to D1, and what it said. */
  reportedAt?: number;
  reportedStatus?: string;
  reportedError?: string;
  stopped: boolean;
}

export interface SourceStatus {
  readonly configured: boolean;
  readonly status: "active" | "failing" | "stopped";
  readonly intervalMs?: number;
  readonly nextPollAt?: string;
  readonly lastCheckedAt?: string;
  readonly lastChangedAt?: string;
  readonly lastError?: string;
  readonly failures: number;
  readonly pendingHandoffs: number;
  readonly seenItems: number;
}

/** After this many consecutive failures a source is reported as failing, though polling continues. */
const FAILING_AFTER = 3;
const MAX_BACKOFF_MS = 60 * 60_000;
/** An unchanged, healthy source still confirms it is alive this often. Nothing else is written to D1 for it. */
const HEARTBEAT_MS = 5 * 60_000;
const SEEN_LIMIT = 5_000;

/**
 * One poller per distinct source, however many subscriptions consume it.
 *
 * Everything that changes on every poll lives here: the HTTP cursor, the fingerprints of items
 * already seen, backoff, and an outbox of observations found but not yet handed off. D1 hears
 * from a source only when something changes or a heartbeat is due.
 *
 * The outbox is what makes a poll safe to interrupt. New items are written to it, and marked
 * seen, in one synchronous step; they leave it only after R2, D1 and the queue have each
 * accepted them. An alarm that dies half way is retried, and starts by emptying the outbox.
 */
export class SourceObject extends DurableObject<SubscriptionsEnv> {
  constructor(ctx: DurableObjectState, env: SubscriptionsEnv) {
    super(ctx, env);
    ctx.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS seen (key TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, observation_id TEXT, at INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT NOT NULL);
    `);
  }

  /** Creates or updates the poller. Called whenever the set of subscriptions consuming the source changes. */
  async configure(config: SourceConfig): Promise<void> {
    const existing = await this.ctx.storage.get<State>("state");
    const state: State = existing
      ? { ...existing, ...config, backfill: Math.max(existing.initialized ? 0 : existing.backfill, config.backfill), stopped: false }
      : { ...config, cursor: {}, initialized: false, failures: 0, stopped: false };
    // A changed request invalidates the conditional-request cursor, but not what has been seen.
    if (existing && JSON.stringify(existing.config) !== JSON.stringify(config.config)) state.cursor = {};
    await this.ctx.storage.put("state", state);

    const alarm = await this.ctx.storage.getAlarm();
    const soonest = Date.now() + (existing ? state.intervalMs : 0);
    if (alarm === null || alarm > soonest) await this.ctx.storage.setAlarm(soonest);
  }

  /** Stops polling. Cursor and seen items are kept in case the source is subscribed to again. */
  async stop(): Promise<void> {
    const state = await this.ctx.storage.get<State>("state");
    if (state) await this.ctx.storage.put("state", { ...state, stopped: true });
    await this.ctx.storage.deleteAlarm();
  }

  /** Polls immediately, outside the schedule. */
  async pollNow(): Promise<{ observations: number; error?: string }> {
    const state = await this.ctx.storage.get<State>("state");
    if (!state) return { observations: 0, error: "not configured" };
    return this.runPoll(state);
  }

  async status(): Promise<SourceStatus> {
    const state = await this.ctx.storage.get<State>("state");
    const alarm = await this.ctx.storage.getAlarm();
    const count = (table: string) => this.ctx.storage.sql.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${table}`).one().n;
    return {
      configured: state !== undefined,
      status: !state || state.stopped ? "stopped" : state.failures >= FAILING_AFTER ? "failing" : "active",
      intervalMs: state?.intervalMs,
      nextPollAt: alarm ? new Date(alarm).toISOString() : undefined,
      lastCheckedAt: state?.lastCheckedAt,
      lastChangedAt: state?.lastChangedAt,
      lastError: state?.lastError,
      failures: state?.failures ?? 0,
      pendingHandoffs: count("outbox"),
      seenItems: count("seen"),
    };
  }

  override async alarm(): Promise<void> {
    const state = await this.ctx.storage.get<State>("state");
    if (!state || state.stopped) return;
    await this.runPoll(state);
  }

  private async runPoll(state: State): Promise<{ observations: number; error?: string }> {
    let observations = 0;
    let delay = state.intervalMs;
    let error: string | undefined;
    try {
      observations += await this.flushOutbox(state);
      const found = await this.acquire(state);
      observations += await this.flushOutbox(state);
      state.failures = 0;
      state.lastError = undefined;
      state.lastCheckedAt = nowIso();
      if (found > 0) state.lastChangedAt = state.lastCheckedAt;
    } catch (cause) {
      error = errorMessage(cause);
      state.failures += 1;
      state.lastError = error;
      const wait = cause instanceof PollError ? cause.retryAfterMs : undefined;
      delay = Math.max(wait ?? 0, backoffMs(state.failures, state.intervalMs, MAX_BACKOFF_MS));
      log("warn", "source poll failed", { sourceId: state.sourceId, failures: state.failures, error });
    }

    await this.report(state, observations > 0);
    await this.ctx.storage.put("state", state);
    if (!state.stopped) await this.ctx.storage.setAlarm(Date.now() + delay);
    return { observations, error };
  }

  /** Fetches the source and moves anything new into the outbox. Returns how many items were new. */
  private async acquire(state: State): Promise<number> {
    const outcome = await poll(this.env, state.type, state.config, state.cursor);
    state.cursor = outcome.cursor;
    const sql = this.ctx.storage.sql;
    const now = Date.now();

    if (outcome.kind === "unchanged") {
      state.initialized = true;
      return 0;
    }

    if (outcome.kind === "document") {
      const { candidate } = outcome;
      if (state.document?.fingerprint === candidate.fingerprint) return 0;
      // The first sight of a page is its baseline, not a change, unless a subscription asked for it.
      const emit = state.initialized || state.backfill > 0;
      const previousId = state.document?.observationId;
      if (emit) sql.exec("INSERT INTO outbox (payload) VALUES (?)", JSON.stringify(this.toObservation(state, candidate, previousId)));
      state.document = { fingerprint: candidate.fingerprint, observationId: previousId ?? "" };
      state.initialized = true;
      return emit ? 1 : 0;
    }

    // No awaits from here to the end of the block: seen-marking and the outbox move together.
    let fresh = 0;
    let backfilled = 0;
    for (const candidate of outcome.candidates) {
      const known = sql.exec<{ fingerprint: string; observation_id: string | null }>(
        "SELECT fingerprint, observation_id FROM seen WHERE key = ?",
        candidate.itemKey,
      ).toArray()[0];
      if (known?.fingerprint === candidate.fingerprint) continue;
      const emit = state.initialized || backfilled < state.backfill;
      if (emit) {
        if (!state.initialized) backfilled += 1;
        fresh += 1;
        sql.exec(
          "INSERT INTO outbox (payload) VALUES (?)",
          JSON.stringify(this.toObservation(state, candidate, known?.observation_id ?? undefined)),
        );
      }
      sql.exec(
        "INSERT INTO seen (key, fingerprint, at) VALUES (?, ?, ?) ON CONFLICT (key) DO UPDATE SET fingerprint = excluded.fingerprint, at = excluded.at",
        candidate.itemKey,
        candidate.fingerprint,
        now,
      );
    }
    state.initialized = true;
    sql.exec("DELETE FROM seen WHERE key IN (SELECT key FROM seen ORDER BY at DESC LIMIT -1 OFFSET ?)", SEEN_LIMIT);
    return fresh;
  }

  private toObservation(state: State, candidate: Candidate, previousId: string | undefined): NewObservation {
    return {
      sourceId: state.sourceId,
      itemKey: candidate.itemKey,
      contentType: candidate.contentType,
      body: candidate.body,
      url: candidate.url,
      publishedAt: candidate.publishedAt,
      previousId: previousId || undefined,
      metadata: candidate.metadata,
    };
  }

  /** Hands off everything in the outbox, oldest first. Stops, and leaves the rest, on the first failure. */
  private async flushOutbox(state: State): Promise<number> {
    const sql = this.ctx.storage.sql;
    const pending = sql.exec<{ id: number; payload: string }>("SELECT id, payload FROM outbox ORDER BY id").toArray();
    for (const row of pending) {
      const observation = JSON.parse(row.payload) as NewObservation;
      const { id } = await recordObservation(this.env, observation);
      sql.exec("DELETE FROM outbox WHERE id = ?", row.id);
      sql.exec("UPDATE seen SET observation_id = ? WHERE key = ?", id, observation.itemKey);
      if (state.document) state.document.observationId = id;
    }
    return pending.length;
  }

  /** Writes health to D1 when it changes, when something was observed, or when a heartbeat is due. */
  private async report(state: State, observed: boolean): Promise<void> {
    const status = state.failures >= FAILING_AFTER ? "failing" : "active";
    const due = !state.reportedAt || Date.now() - state.reportedAt >= HEARTBEAT_MS;
    if (!observed && !due && status === state.reportedStatus && state.lastError === state.reportedError) return;
    try {
      await this.env.DB.prepare(
        "UPDATE sources SET status = ?, last_checked_at = COALESCE(?, last_checked_at), last_error = ?, consecutive_failures = ? WHERE id = ?",
      )
        .bind(status, state.lastCheckedAt ?? null, state.lastError ?? null, state.failures, state.sourceId)
        .run();
      state.reportedAt = Date.now();
      state.reportedStatus = status;
      state.reportedError = state.lastError;
    } catch (cause) {
      log("warn", "could not report source health", { sourceId: state.sourceId, error: errorMessage(cause) });
    }
  }
}
