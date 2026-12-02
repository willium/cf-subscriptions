import { DurableObject } from "cloudflare:workers";
import type { SubscriptionEvent } from "../core/types";
import type { StateEntry } from "../sdk/runtime";
import type { SubscriptionsEnv } from "./env";
import { eventObservationIds, type EventRow } from "./store";

export type LiveMessage =
  | { readonly type: "event"; readonly seq: number; readonly event: SubscriptionEvent }
  /** An existing event gained a corroborating observation. */
  | { readonly type: "event.updated"; readonly seq: number; readonly event: SubscriptionEvent };

/**
 * One per subscription. Two jobs, both of which need a single place that every run of the subscription can reach:
 *
 * - Live fan-out. Connected clients get each event as it is emitted, over WebSocket (which
 *   hibernates, so an idle subscriber costs nothing) or server-sent events. A client that
 *   reconnects passes the last sequence number it saw and is caught up from D1 first.
 * - Durable step state. `Subscription.scan`, `Subscription.changed` and `Subscription.count` keep their state here,
 *   written by compare-and-swap so concurrent runs cannot lose an update.
 *
 * The subscription itself does not run here, and keeps running with no one connected.
 */
export class SubscriptionObject extends DurableObject<SubscriptionsEnv> {
  private readonly streams = new Set<WritableStreamDefaultWriter<Uint8Array>>();
  private readonly encoder = new TextEncoder();

  constructor(ctx: DurableObjectState, env: SubscriptionsEnv) {
    super(ctx, env);
    ctx.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS state (
        key TEXT PRIMARY KEY, value TEXT NOT NULL, version INTEGER NOT NULL,
        run_id TEXT NOT NULL, output TEXT, updated_at INTEGER NOT NULL
      );
    `);
  }

  // -- durable step state -------------------------------------------------------------------

  read(key: string): StateEntry | undefined {
    const row = this.ctx.storage.sql
      .exec<{ value: string; version: number; run_id: string; output: string | null }>(
        "SELECT value, version, run_id, output FROM state WHERE key = ?",
        key,
      )
      .toArray()[0];
    if (!row) return undefined;
    return {
      value: JSON.parse(row.value) as unknown,
      version: row.version,
      runId: row.run_id,
      output: row.output === null ? undefined : (JSON.parse(row.output) as unknown),
    };
  }

  /** Writes only if no one else has since `expectVersion` was read. Synchronous, so it cannot interleave. */
  write(key: string, next: { value: unknown; expectVersion: number; runId: string; output: unknown }): boolean {
    const sql = this.ctx.storage.sql;
    const current = sql.exec<{ version: number }>("SELECT version FROM state WHERE key = ?", key).toArray()[0];
    if ((current?.version ?? 0) !== next.expectVersion) return false;
    sql.exec(
      `INSERT INTO state (key, value, version, run_id, output, updated_at) VALUES (?, ?, ?, ?, ?, ?)
       ON CONFLICT (key) DO UPDATE SET value = excluded.value, version = excluded.version,
         run_id = excluded.run_id, output = excluded.output, updated_at = excluded.updated_at`,
      key,
      JSON.stringify(next.value ?? null),
      next.expectVersion + 1,
      next.runId,
      next.output === undefined ? null : JSON.stringify(next.output),
      Date.now(),
    );
    return true;
  }

  /** Removes the state a replay left behind. */
  clearScope(scope: string): void {
    this.ctx.storage.sql.exec("DELETE FROM state WHERE key >= ? AND key < ?", `${scope}:`, `${scope};`);
  }

  // -- live fan-out -------------------------------------------------------------------------

  publish(message: LiveMessage): void {
    const text = JSON.stringify(message);
    for (const socket of this.ctx.getWebSockets()) {
      try {
        socket.send(text);
      } catch {
        // The socket is closing; the runtime will drop it.
      }
    }
    void this.writeAll(`id: ${message.seq}\nevent: ${message.type}\ndata: ${JSON.stringify(message.event)}\n\n`);
  }

  /** `GET ?subscription=<id>&cursor=<seq>`, as a WebSocket upgrade or as an event stream. */
  override async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const subscriptionId = url.searchParams.get("subscription");
    if (!subscriptionId) return new Response("missing subscription", { status: 400 });
    const cursor = Number(url.searchParams.get("cursor") ?? request.headers.get("last-event-id") ?? 0) || 0;

    if (request.headers.get("upgrade")?.toLowerCase() === "websocket") {
      const pair = new WebSocketPair();
      this.ctx.acceptWebSocket(pair[1]);
      // Accept first, then catch up: an event emitted during the catch-up is sent live, and the
      // client drops whichever copy has the sequence number it already holds.
      for (const message of await this.since(subscriptionId, cursor)) pair[1].send(JSON.stringify(message));
      return new Response(null, { status: 101, webSocket: pair[0] });
    }

    const { readable, writable } = new TransformStream<Uint8Array, Uint8Array>();
    const writer = writable.getWriter();
    this.streams.add(writer);
    void (async () => {
      await writer.write(this.encoder.encode(": connected\n\n"));
      for (const message of await this.since(subscriptionId, cursor)) {
        await writer.write(
          this.encoder.encode(`id: ${message.seq}\nevent: ${message.type}\ndata: ${JSON.stringify(message.event)}\n\n`),
        );
      }
    })().catch(() => this.streams.delete(writer));
    request.signal.addEventListener("abort", () => {
      this.streams.delete(writer);
      void writer.close().catch(() => undefined);
    });
    return new Response(readable, {
      headers: { "content-type": "text/event-stream", "cache-control": "no-cache, no-transform" },
    });
  }

  override webSocketMessage(socket: WebSocket, message: string | ArrayBuffer): void {
    if (message === "ping") socket.send("pong");
  }

  override webSocketClose(socket: WebSocket, code: number): void {
    try {
      socket.close(code === 1005 || code === 1006 ? 1000 : code);
    } catch {
      // Already closed.
    }
  }

  private async writeAll(frame: string): Promise<void> {
    const bytes = this.encoder.encode(frame);
    for (const writer of this.streams) {
      try {
        await writer.write(bytes);
      } catch {
        this.streams.delete(writer);
      }
    }
  }

  private async since(subscriptionId: string, cursor: number): Promise<Array<LiveMessage>> {
    const rows = await this.env.DB.prepare(
      "SELECT * FROM events WHERE subscription_id = ? AND replay_id IS NULL AND seq > ? ORDER BY seq LIMIT 500",
    )
      .bind(subscriptionId, cursor)
      .all<EventRow>();
    return Promise.all(rows.results.map(async (row) => ({ type: "event" as const, seq: row.seq, event: await toEvent(this.env.DB, row) })));
  }
}

export async function toEvent(db: D1Database, row: EventRow): Promise<SubscriptionEvent> {
  return {
    id: row.id,
    subscriptionId: row.subscription_id,
    subscriptionVersion: row.subscription_version,
    createdAt: row.created_at,
    observationIds: await eventObservationIds(db, row.id, row.run_id),
    data: JSON.parse(row.data) as unknown,
    decision: row.decision ? (JSON.parse(row.decision) as SubscriptionEvent["decision"]) : undefined,
  };
}
