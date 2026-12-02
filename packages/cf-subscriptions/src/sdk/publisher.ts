import type { PushedObservation } from "../runtime/ingest";
import type { PublishFrame, PublishReply } from "../runtime/source-object";
import { type ClientConfig, SubscriptionsError } from "./client";

/**
 * The writing end of a stream, for a process that is not on Cloudflare: a script, a daemon, a
 * loop around a browser. It holds one socket open and writes a record whenever it has one.
 *
 *   const notifications = await Publisher.connect({ url, token }, "x-notifications");
 *   await notifications.publish({ json: { text }, metadata: { from } });
 *
 * or, to forward something that is already a stream:
 *
 *   await incoming.pipeTo(notifications.writable);
 *
 * Whatever consumes `Source.custom({ name: "x-notifications" })` receives each record. The
 * publisher does not know what that is, and nothing needs to be subscribed for it to write.
 */
export interface Publisher {
  /** Resolves once the record is durable. Survives reconnects: a record not yet acknowledged is sent again. */
  publish(record: PushedObservation): Promise<Published>;
  /** The same thing as a sink. A write completes when its record is acknowledged, so a fast source is slowed to what is stored. */
  readonly writable: WritableStream<PushedObservation>;
  readonly state: PublisherState;
  /** Closes the socket. Records still unacknowledged are rejected. */
  close(): void;
}

export interface Published {
  readonly observationId: string;
  /** The stream already held this exact record. Nothing runs twice for it. */
  readonly duplicate: boolean;
}

export type PublisherState = "open" | "reconnecting" | "closed";

export interface PublisherOptions {
  /** Called when the connection is lost, regained or closed. */
  readonly onState?: (state: PublisherState) => void;
  /** How often an idle connection says it is still there. Default 30 seconds. */
  readonly keepAliveMs?: number;
}

/** Must match `PUBLISH_PROTOCOL` in the runtime, which this module cannot import: it runs anywhere. */
const PROTOCOL = "cf-subscriptions.publish.v1";
const MAX_BACKOFF_MS = 30_000;

interface Pending {
  readonly frame: string;
  readonly resolve: (published: Published) => void;
  readonly reject: (error: SubscriptionsError) => void;
}

function base64url(text: string): string {
  const bytes = new TextEncoder().encode(text);
  return btoa(String.fromCharCode(...bytes))
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "");
}

/** Opens the socket, by whichever route the caller's runtime has. Rejects if the stream will not take it. */
async function open(config: ClientConfig, stream: string): Promise<WebSocket> {
  const endpoint = new URL(`/v1/streams/${encodeURIComponent(stream)}`, config.url);
  if (config.fetch) {
    // From a Worker, through a service binding: an upgrade is a fetch, and headers can be set.
    const response = await config.fetch(endpoint, { headers: { authorization: `Bearer ${config.token}`, upgrade: "websocket" } });
    const socket = (response as { webSocket?: WebSocket | null }).webSocket;
    if (!socket) {
      const body = (await response.json().catch(() => ({}))) as { error?: string };
      throw new SubscriptionsError({ status: response.status, message: body.error ?? `Could not publish to ${stream}` });
    }
    (socket as WebSocket & { accept(): void }).accept();
    return socket;
  }
  endpoint.protocol = endpoint.protocol === "http:" ? "ws:" : "wss:";
  return new Promise((resolve, reject) => {
    // A standard WebSocket cannot set headers, so the token travels as a subprotocol.
    const socket = new WebSocket(endpoint.toString(), [PROTOCOL, `bearer.${base64url(config.token)}`]);
    const failed = () => reject(new SubscriptionsError({ status: 0, message: `Could not connect to ${endpoint.origin} to publish to ${stream}` }));
    socket.addEventListener("error", failed, { once: true });
    socket.addEventListener("close", failed, { once: true });
    socket.addEventListener(
      "open",
      () => {
        socket.removeEventListener("error", failed);
        socket.removeEventListener("close", failed);
        resolve(socket);
      },
      { once: true },
    );
  });
}

async function connect(config: ClientConfig, stream: string, options: PublisherOptions = {}): Promise<Publisher> {
  const pending = new Map<number, Pending>();
  let state: PublisherState = "reconnecting";
  let socket: WebSocket | undefined;
  let next = 0;
  let attempts = 0;

  const become = (to: PublisherState) => {
    if (state === to) return;
    state = to;
    options.onState?.(to);
  };

  const attach = (opened: WebSocket) => {
    socket = opened;
    attempts = 0;
    opened.addEventListener("message", (event) => {
      if (event.data === "pong") return;
      const reply = JSON.parse(String(event.data)) as PublishReply;
      const seq = "ack" in reply ? reply.ack : reply.seq;
      const waiting = seq === null ? undefined : pending.get(seq);
      if (!waiting || seq === null) return;
      if ("ack" in reply) {
        pending.delete(seq);
        waiting.resolve({ observationId: reply.observationId, duplicate: reply.duplicate });
      } else if (reply.retryable) {
        // Stored nowhere, or only partly. Sending it again lands on the same observation.
        setTimeout(() => socket === opened && pending.has(seq) && opened.send(waiting.frame), 1000);
      } else {
        pending.delete(seq);
        waiting.reject(new SubscriptionsError({ status: 400, message: reply.error }));
      }
    });
    opened.addEventListener("close", () => {
      if (socket !== opened) return;
      socket = undefined;
      if (state !== "closed") reconnect();
    });
    become("open");
    // Whatever was written while disconnected, or never acknowledged, in the order it was written.
    for (const waiting of pending.values()) opened.send(waiting.frame);
  };

  const reconnect = () => {
    become("reconnecting");
    const delay = Math.min(MAX_BACKOFF_MS, 500 * 2 ** attempts++);
    setTimeout(() => {
      if (state === "closed") return;
      open(config, stream).then(
        (opened) => (state === "closed" ? opened.close() : attach(opened)),
        () => reconnect(),
      );
    }, delay);
  };

  // The first connection is the caller's to hear about: a wrong URL or token fails here, not silently later.
  attach(await open(config, stream));

  const keepAlive = setInterval(() => {
    if (socket?.readyState === 1) socket.send("ping");
  }, options.keepAliveMs ?? 30_000);
  (keepAlive as { unref?: () => void }).unref?.();

  const publish = (record: PushedObservation): Promise<Published> => {
    if (state === "closed") return Promise.reject(new SubscriptionsError({ status: 0, message: "The publisher is closed" }));
    const seq = next++;
    const frame = JSON.stringify({ ...record, seq } satisfies PublishFrame);
    return new Promise((resolve, reject) => {
      pending.set(seq, { frame, resolve, reject });
      if (socket?.readyState === 1) socket.send(frame);
    });
  };

  const close = () => {
    if (state === "closed") return;
    become("closed");
    clearInterval(keepAlive);
    socket?.close(1000);
    socket = undefined;
    for (const waiting of pending.values()) waiting.reject(new SubscriptionsError({ status: 0, message: "The publisher was closed before this record was acknowledged" }));
    pending.clear();
  };

  return {
    publish,
    close,
    get state() {
      return state;
    },
    writable: new WritableStream<PushedObservation>({
      write: async (record) => void (await publish(record)),
      close,
      abort: close,
    }),
  };
}

export const Publisher = { connect };
