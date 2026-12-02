import { DurableObject } from "cloudflare:workers";
import { assertPublicUrl } from "../core/ssrf";
import type { SourceType } from "../core/types";
import { backoffMs, errorMessage, getPath, nowIso, sha256 } from "../core/util";
import { log, type SubscriptionsEnv } from "./env";
import { MAX_BODY_CHARS, type NewObservation, recordObservation } from "./observations";
import { type Candidate, type HttpCursor, poll, PollError, secret, USER_AGENT } from "./poll";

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

/** A source Subscriptions holds a connection open to. */
export interface ListenConfig {
  readonly sourceId: string;
  readonly config: Record<string, unknown>;
}

interface Listener extends ListenConfig {
  stopped: boolean;
  failures: number;
  lastError?: string;
  connectedAt?: string;
  lastMessageAt?: string;
  messages: number;
  reportedAt?: number;
  reportedStatus?: string;
  reportedError?: string;
}

export interface ConnectionStatus {
  readonly connected: boolean;
  readonly connectedAt?: string;
  readonly lastMessageAt?: string;
  readonly messages: number;
  readonly failures: number;
  readonly lastError?: string;
}

/** How often a connected source is checked on. Also the longest a lost connection goes unnoticed. */
const WATCH_MS = 30_000;
const MAX_RECONNECT_MS = 60_000;

/** After this many consecutive failures a source is reported as failing, though polling continues. */
const FAILING_AFTER = 3;
const MAX_BACKOFF_MS = 60 * 60_000;
/** An unchanged, healthy source still confirms it is alive this often. Nothing else is written to D1 for it. */
const HEARTBEAT_MS = 5 * 60_000;
const SEEN_LIMIT = 5_000;

/**
 * One per distinct source, however many subscriptions consume it: its poller, or for a source
 * that is a stream, the one connection to it.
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
  /** The open connection, when this source is a stream. Lives only as long as this instance does. */
  private live?: { readonly socket: WebSocket; readonly listener: Listener };
  private connecting?: Promise<void>;
  /** Incremented whenever the desired connection changes or stops, so an in-flight dial discards itself. */
  private epoch = 0;
  private draining: Promise<void> = Promise.resolve();
  private readonly decoder = new TextDecoder();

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
    const listener = await this.ctx.storage.get<Listener>("listener");
    if (listener) return listener.stopped ? undefined : this.watch(listener);
    const state = await this.ctx.storage.get<State>("state");
    if (!state || state.stopped) return;
    await this.runPoll(state);
  }

  // -- listening ----------------------------------------------------------------------------

  /**
   * Connects to a stream and stays connected. Called whenever the set of subscriptions consuming
   * the source changes, so it does nothing if the connection it would make is already there.
   *
   * The socket is held in memory. Whatever ends this instance ends the connection too, and the
   * alarm is what notices: it runs every half minute, finds no socket, and connects again.
   * Messages sent while no one was connected are the stream's to resend or not.
   */
  async listen(config: ListenConfig): Promise<void> {
    const existing = await this.ctx.storage.get<Listener>("listener");
    const changed = !existing || JSON.stringify(existing.config) !== JSON.stringify(config.config);
    if (changed) this.drop();
    else if (this.live) this.live.listener.reportedStatus = undefined;
    const listener: Listener = { ...(existing ?? { failures: 0, messages: 0 }), ...config, stopped: false, reportedStatus: undefined };
    await this.ctx.storage.put("listener", listener);
    await this.watch(listener);
  }

  /** Hangs up. Called when no subscription wants the source any more. */
  async hangUp(): Promise<void> {
    this.drop();
    const listener = await this.ctx.storage.get<Listener>("listener");
    if (listener) await this.ctx.storage.put("listener", { ...listener, stopped: true, connectedAt: undefined });
    await this.ctx.storage.deleteAlarm();
  }

  async connection(): Promise<ConnectionStatus> {
    const listener = this.live?.listener ?? (await this.ctx.storage.get<Listener>("listener"));
    return {
      connected: this.live !== undefined,
      connectedAt: this.live ? listener?.connectedAt : undefined,
      lastMessageAt: listener?.lastMessageAt,
      messages: listener?.messages ?? 0,
      failures: listener?.failures ?? 0,
      lastError: listener?.lastError,
    };
  }

  private drop(): void {
    this.epoch += 1;
    this.connecting = undefined;
    const socket = this.live?.socket;
    this.live = undefined;
    try {
      socket?.close(1000);
    } catch {
      // Already closed.
    }
  }

  /** Makes sure the connection is up, hands off anything waiting, and arranges to look again. */
  private async watch(stored: Listener): Promise<void> {
    const gen = this.epoch;
    const listener = this.live?.listener ?? stored;
    if (!this.live) {
      let pending = this.connecting;
      if (!pending) {
        pending = this.dial(listener, gen).finally(() => {
          if (this.connecting === pending) this.connecting = undefined;
        });
        this.connecting = pending;
      }
      await pending;
    }
    if (gen !== this.epoch) return;
    await this.drain();
    if (gen !== this.epoch) return;
    const connected = this.live !== undefined;
    await this.reportConnection(listener);
    if (gen !== this.epoch) return;
    await this.ctx.storage.put("listener", listener);
    if (gen === this.epoch && !listener.stopped) {
      await this.ctx.storage.setAlarm(Date.now() + (connected ? WATCH_MS : backoffMs(listener.failures, 1000, MAX_RECONNECT_MS)));
    }
  }

  private async dial(listener: Listener, gen: number): Promise<void> {
    try {
      // An outgoing WebSocket is a fetch that asks to be upgraded.
      const url = assertPublicUrl(String(listener.config.url).replace(/^ws/, "http"));
      const headers = new Headers({ "user-agent": USER_AGENT });
      for (const [name, value] of Object.entries((listener.config.headers as Record<string, string | { secret: string }>) ?? {})) {
        headers.set(name, typeof value === "string" ? value : secret(this.env, value.secret));
      }
      headers.set("upgrade", "websocket");
      const response = await fetch(url, { headers });
      const socket = response.webSocket;
      if (gen !== this.epoch) {
        if (socket) {
          socket.accept();
          socket.close(1000);
        }
        return;
      }
      if (!socket) throw new Error(`${url.host} answered ${response.status} instead of accepting a WebSocket`);
      socket.accept();
      this.live = { socket, listener };
      socket.addEventListener("message", (event) => this.receive(socket, event.data));
      socket.addEventListener("close", (event) => this.lost(socket, `${url.host} closed the connection (${event.code})`));
      socket.addEventListener("error", () => this.lost(socket, `The connection to ${url.host} failed`));
      listener.failures = 0;
      listener.lastError = undefined;
      listener.connectedAt = nowIso();
    } catch (cause) {
      if (gen !== this.epoch) return;
      listener.failures += 1;
      listener.lastError = errorMessage(cause);
      log("warn", "could not connect to source", { sourceId: listener.sourceId, failures: listener.failures, error: listener.lastError });
    }
  }

  /** A message is in the outbox before anything is awaited, so messages are handed off in the order they came. */
  private receive(socket: WebSocket, data: string | ArrayBuffer): void {
    if (this.live?.socket !== socket) return;
    const { listener } = this.live;
    const raw = typeof data === "string" ? data : this.decoder.decode(data);
    if (raw === "") return;
    const body = raw.length > MAX_BODY_CHARS ? raw.slice(0, MAX_BODY_CHARS) : raw;
    let json: unknown;
    if (raw.length <= MAX_BODY_CHARS) {
      try {
        json = JSON.parse(body);
      } catch {
        // Not JSON; it is kept as text.
      }
    }
    const key = typeof listener.config.key === "string" && json !== undefined ? getPath(json, listener.config.key) : undefined;
    const observation: NewObservation = {
      sourceId: listener.sourceId,
      // Left empty when the message does not say what it is. The hand-off fills it with a hash of the message.
      itemKey: key === undefined || key === null ? "" : String(key),
      contentType: json === undefined ? "text/plain" : "application/json",
      body,
    };
    this.ctx.storage.sql.exec("INSERT INTO outbox (payload) VALUES (?)", JSON.stringify(observation));
    listener.messages += 1;
    listener.lastMessageAt = nowIso();
    this.ctx.waitUntil(this.drain());
  }

  private lost(socket: WebSocket, why: string): void {
    if (this.live?.socket !== socket) return;
    const { listener } = this.live;
    this.drop();
    const gen = this.epoch;
    listener.failures += 1;
    listener.lastError = why;
    log("warn", "lost the connection to a source", { sourceId: listener.sourceId, error: why });
    // The alarm reconnects, soon: a stream that restarts should not be missed for half a minute.
    this.ctx.waitUntil(
      (async () => {
        if (this.epoch !== gen) return;
        await this.ctx.storage.put("listener", listener);
        if (this.epoch !== gen) return;
        await this.ctx.storage.setAlarm(Date.now() + backoffMs(listener.failures, 1000, MAX_RECONNECT_MS));
      })(),
    );
  }

  /** Empties the outbox, one hand-off at a time. What cannot be handed off stays for the next message or the alarm. */
  private drain(): Promise<void> {
    this.draining = this.draining
      .then(() => this.flushOutbox())
      .then(
        () => undefined,
        (cause) => log("warn", "could not hand off observations", { error: errorMessage(cause) }),
      );
    return this.draining;
  }

  /** Writes a connection's health to D1 when it changes, or when a heartbeat is due. */
  private async reportConnection(listener: Listener): Promise<void> {
    const status = listener.failures >= FAILING_AFTER ? "failing" : "active";
    const due = !listener.reportedAt || Date.now() - listener.reportedAt >= HEARTBEAT_MS;
    if (!due && status === listener.reportedStatus && listener.lastError === listener.reportedError) return;
    try {
      await this.env.DB.prepare("UPDATE sources SET status = ?, last_checked_at = ?, last_error = ?, consecutive_failures = ? WHERE id = ? AND status != 'idle'")
        .bind(status, this.live ? nowIso() : null, listener.lastError ?? null, listener.failures, listener.sourceId)
        .run();
      listener.reportedAt = Date.now();
      listener.reportedStatus = status;
      listener.reportedError = listener.lastError;
    } catch (cause) {
      log("warn", "could not report source health", { sourceId: listener.sourceId, error: errorMessage(cause) });
    }
  }

  // -- polling ------------------------------------------------------------------------------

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
  private async flushOutbox(state?: State): Promise<number> {
    const sql = this.ctx.storage.sql;
    const pending = sql.exec<{ id: number; payload: string }>("SELECT id, payload FROM outbox ORDER BY id").toArray();
    for (const row of pending) {
      const stored = JSON.parse(row.payload) as NewObservation;
      const observation = stored.itemKey ? stored : { ...stored, itemKey: await sha256(stored.body) };
      const { id } = await recordObservation(this.env, observation);
      sql.exec("DELETE FROM outbox WHERE id = ?", row.id);
      sql.exec("UPDATE seen SET observation_id = ? WHERE key = ?", id, observation.itemKey);
      if (state?.document) state.document.observationId = id;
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
