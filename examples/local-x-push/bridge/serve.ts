/**
 * The serving half of the bridge: a WebSocket endpoint that writes each event to whoever is
 * connected. That is the whole contract with Cloudflare Subscriptions. It is an ordinary stream at
 * an ordinary URL; a tunnel gives it one that Subscriptions can reach.
 *
 * Runs under Bun, which serves WebSockets and keeps idle connections alive with pings by itself.
 */
import { timingSafeEqual } from "node:crypto";
import type { XEvent } from "../src/event";

declare const Bun: any;

function sameHeader(given: string | null, expected: string): boolean {
  if (given === null) return false;
  const a = Buffer.from(given);
  const b = Buffer.from(expected);
  return a.length === b.length && timingSafeEqual(a, b);
}

export interface EventServer {
  /** Writes an event to every connection, and remembers it for the next one. */
  emit(event: XEvent): void;
  /** How many connections are open right now. With none, events are only remembered. */
  readonly subscribers: number;
  stop(): void;
}

export interface ServeOptions {
  readonly port: number;
  /** The exact `Authorization` header a connection must present. Leave unset only on a private network. */
  readonly authorization?: string;
  /**
   * How many recent events a new connection is sent first. Subscriptions reconnects after a
   * drop, and this covers what it missed; what it had already seen has the same `id` and is
   * recognized, so nothing runs twice.
   */
  readonly replay?: number;
}

const PATH = "/notifications";
const TOPIC = "events";

export function serveEvents(options: ServeOptions): EventServer {
  const recent: Array<string> = [];
  const keep = options.replay ?? 50;

  const server = Bun.serve({
    port: options.port,
    fetch(request: Request, upgrading: { upgrade(request: Request): boolean }) {
      if (new URL(request.url).pathname !== PATH) return new Response("Not found", { status: 404 });
      if (options.authorization && !sameHeader(request.headers.get("authorization"), options.authorization)) return new Response("Unauthorized", { status: 401 });
      return upgrading.upgrade(request) ? undefined : new Response("Expected a WebSocket", { status: 426 });
    },
    websocket: {
      idleTimeout: 60,
      sendPings: true,
      open(socket: { subscribe(topic: string): void; send(message: string): void }) {
        socket.subscribe(TOPIC);
        for (const message of recent) socket.send(message);
        console.log(`[bridge] a subscriber connected; sent the last ${recent.length} events`);
      },
      // A subscriber only listens.
      message() {},
      close() {
        console.log("[bridge] a subscriber disconnected");
      },
    },
  });

  return {
    emit(event) {
      const message = JSON.stringify(event);
      recent.push(message);
      if (recent.length > keep) recent.shift();
      server.publish(TOPIC, message);
    },
    get subscribers() {
      return server.subscriberCount(TOPIC) as number;
    },
    stop: () => server.stop(true),
  };
}

export const streamPath = PATH;
