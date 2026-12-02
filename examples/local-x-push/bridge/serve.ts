/**
 * The serving half of the bridge: a WebSocket endpoint that writes each signal to whoever is
 * connected. That is the whole contract with Cloudflare Subscriptions. It is an ordinary stream at
 * an ordinary URL; a tunnel gives it one that Subscriptions can reach.
 *
 * Runs under Bun, which serves WebSockets and keeps idle connections alive with pings by itself.
 */
import type { XSignal } from "../src/signal";

declare const Bun: any;

export interface SignalServer {
  /** Writes a signal to every connection, and remembers it for the next one. */
  emit(signal: XSignal): void;
  /** How many connections are open right now. With none, signals are only remembered. */
  readonly subscribers: number;
  stop(): void;
}

export interface ServeOptions {
  readonly port: number;
  /** The exact `Authorization` header a connection must present. Leave unset only on a private network. */
  readonly authorization?: string;
  /**
   * How many recent signals a new connection is sent first. Subscriptions reconnects after a
   * drop, and this covers what it missed; what it had already seen has the same `id` and is
   * recognized, so nothing runs twice.
   */
  readonly replay?: number;
}

const PATH = "/notifications";
const TOPIC = "signals";

export function serveSignals(options: ServeOptions): SignalServer {
  const recent: Array<string> = [];
  const keep = options.replay ?? 50;

  const server = Bun.serve({
    port: options.port,
    fetch(request: Request, upgrading: { upgrade(request: Request): boolean }) {
      if (new URL(request.url).pathname !== PATH) return new Response("Not found", { status: 404 });
      if (options.authorization && request.headers.get("authorization") !== options.authorization) return new Response("Unauthorized", { status: 401 });
      return upgrading.upgrade(request) ? undefined : new Response("Expected a WebSocket", { status: 426 });
    },
    websocket: {
      idleTimeout: 60,
      sendPings: true,
      open(socket: { subscribe(topic: string): void; send(message: string): void }) {
        socket.subscribe(TOPIC);
        for (const message of recent) socket.send(message);
        console.log(`[bridge] a subscriber connected; sent the last ${recent.length} signals`);
      },
      // A subscriber only listens.
      message() {},
      close() {
        console.log("[bridge] a subscriber disconnected");
      },
    },
  });

  return {
    emit(signal) {
      const message = JSON.stringify(signal);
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
