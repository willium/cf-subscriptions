import { DurableObject } from "cloudflare:workers";
import type { SubscriptionEvent } from "../core/types";
import type { StateEntry } from "../sdk/runtime";
import type { SubscriptionsEnv } from "./env";
import { MCP_PROTOCOL_VERSION, MCP_SUBSCRIPTION_ID_META, toMcpOccurrence } from "../core/mcp";
import { eventObservationIds, type EventRow } from "./store";

export type LiveMessage =
  | { readonly type: "event"; readonly seq: number; readonly event: SubscriptionEvent }
  /** An existing event gained a corroborating observation. */
  | { readonly type: "event.updated"; readonly seq: number; readonly event: SubscriptionEvent };

interface McpStreamClient {
  readonly writer: WritableStreamDefaultWriter<Uint8Array>;
  readonly eventName: string;
  readonly rpcId: string | number;
  lastSeq: number;
  heartbeat?: ReturnType<typeof setInterval>;
}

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
  private readonly mcpStreams = new Set<McpStreamClient>();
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
    if (message.type === "event") {
      void this.writeMcpEvent(message.seq, message.event);
    }
  }

  /** `GET ?subscription=<id>&cursor=<seq>`, as a WebSocket upgrade, an event stream, or an MCP push stream. */
  override async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const subscriptionId = url.searchParams.get("subscription");
    if (!subscriptionId) return new Response("missing subscription", { status: 400 });
    const cursor = Number(url.searchParams.get("cursor") ?? request.headers.get("last-event-id") ?? 0) || 0;

    if (url.searchParams.get("mode") === "mcp") {
      return this.openMcpStream(request, url, subscriptionId, cursor);
    }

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

  private openMcpStream(request: Request, url: URL, subscriptionId: string, cursor: number): Response {
    const eventName = url.searchParams.get("eventName") ?? subscriptionId;
    const rawRpcId = url.searchParams.get("rpcId");
    let rpcId: string | number = "0";
    if (rawRpcId !== null) {
      try {
        rpcId = JSON.parse(rawRpcId) as string | number;
      } catch {
        rpcId = rawRpcId;
      }
    }
    const truncated = url.searchParams.get("truncated") === "1";
    const heartbeatMs = Math.min(60_000, Math.max(100, Number(url.searchParams.get("heartbeatMs") ?? 15_000) || 15_000));
    const cutoff = url.searchParams.get("cutoff") ?? undefined;

    const { readable, writable } = new TransformStream<Uint8Array, Uint8Array>();
    const writer = writable.getWriter();
    const client: McpStreamClient = { writer, eventName, rpcId, lastSeq: cursor };

    const cleanup = () => {
      if (client.heartbeat) clearInterval(client.heartbeat);
      this.mcpStreams.delete(client);
      void writer.close().catch(() => undefined);
    };

    const writeNotification = async (method: string, params: Record<string, unknown>) => {
      const frame = `data: ${JSON.stringify({
        jsonrpc: "2.0",
        method,
        params: { ...params, _meta: { ...(params._meta as Record<string, unknown> | undefined), [MCP_SUBSCRIPTION_ID_META]: rpcId } },
      })}\n\n`;
      await writer.write(this.encoder.encode(frame));
    };

    this.mcpStreams.add(client);
    void (async () => {
      await writeNotification("notifications/events/active", { heartbeatMs, cursor: String(cursor), truncated });
      for (const message of await this.since(subscriptionId, cursor, cutoff)) {
        if (message.seq <= client.lastSeq) continue;
        client.lastSeq = message.seq;
        const occurrence = toMcpOccurrence(eventName, message.event, message.seq);
        await writeNotification("notifications/events/event", occurrence as unknown as Record<string, unknown>);
      }
      client.heartbeat = setInterval(() => {
        void writeNotification("notifications/events/heartbeat", { cursor: String(client.lastSeq) }).catch(cleanup);
      }, heartbeatMs);
    })().catch(cleanup);

    request.signal.addEventListener("abort", cleanup);
    return new Response(readable, {
      headers: {
        "content-type": "text/event-stream",
        "cache-control": "no-cache, no-transform",
        "mcp-protocol-version": MCP_PROTOCOL_VERSION,
      },
    });
  }

  private async writeMcpEvent(seq: number, event: SubscriptionEvent): Promise<void> {
    for (const client of this.mcpStreams) {
      if (seq <= client.lastSeq) continue;
      client.lastSeq = seq;
      const occurrence = toMcpOccurrence(client.eventName, event, seq);
      const frame = `data: ${JSON.stringify({
        jsonrpc: "2.0",
        method: "notifications/events/event",
        params: { ...occurrence, _meta: { ...occurrence._meta, [MCP_SUBSCRIPTION_ID_META]: client.rpcId } },
      })}\n\n`;
      try {
        await client.writer.write(this.encoder.encode(frame));
      } catch {
        if (client.heartbeat) clearInterval(client.heartbeat);
        this.mcpStreams.delete(client);
      }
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

  private async since(subscriptionId: string, cursor: number, cutoff?: string): Promise<Array<LiveMessage>> {
    const rows = await this.env.DB.prepare(
      `SELECT * FROM events WHERE subscription_id = ? AND replay_id IS NULL AND seq > ? ${cutoff ? "AND created_at >= ?" : ""} ORDER BY seq LIMIT 500`,
    )
      .bind(...(cutoff ? [subscriptionId, cursor, cutoff] : [subscriptionId, cursor]))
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
