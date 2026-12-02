import { Effect } from "effect";
import { toMcpOccurrence } from "../core/mcp";
import { decryptSecret, deriveKey, formatSecret, parseSecret, signedHeaders } from "../core/sign";
import { assertPublicUrl } from "../core/ssrf";
import type { QueueMessage, SubscriptionEvent } from "../core/types";
import { errorMessage, nowIso, summarize } from "../core/util";
import { binding, log, type SubscriptionsEnv } from "./env";
import type { Runtime } from "./runtime";
import type { DeliveryRow, DestinationRow, EventRow } from "./store";
import { toEvent } from "./subscription-object";

/**
 * How long to wait after each failed attempt. Quick at first, for a receiver that blipped; then
 * spread over about ten hours, for one that is having a bad day. After the last one the delivery
 * is dead: kept, visible, and retried only on request.
 */
const RETRY_AFTER_SECONDS = [10, 60, 5 * 60, 15 * 60, 60 * 60, 3 * 60 * 60, 6 * 60 * 60];
export const MAX_ATTEMPTS = RETRY_AFTER_SECONDS.length + 1;
const TIMEOUT_MS = 15_000;

/** Bindings Subscriptions itself runs on. A destination may not point at them. */
export const RESERVED_BINDINGS: ReadonlySet<string> = new Set([
  "DB", "BLOBS", "PROCESS_QUEUE", "DELIVERY_QUEUE", "SOURCE", "SUBSCRIPTION", "AI", "BROWSER", "VECTORS", "REPLAY", "METRICS", "CF_VERSION_METADATA",
]);

/**
 * One attempt at one delivery. The delivery row was written before this is ever called, so an
 * attempt that is interrupted leaves a pending row behind for the reconciler to pick up.
 *
 * Delivery is at-least-once. Every destination receives the event's id, which never changes
 * across attempts, and is expected to treat it as an idempotency key.
 */
export async function attemptDelivery(runtime: Runtime, deliveryId: string): Promise<DeliveryRow["status"]> {
  const { env } = runtime;
  const db = env.DB;
  const delivery = await db.prepare("SELECT * FROM deliveries WHERE id = ?").bind(deliveryId).first<DeliveryRow>();
  if (!delivery || delivery.status === "delivered" || delivery.status === "dead") return delivery?.status ?? "dead";

  const [eventRow, destination] = await Promise.all([
    db.prepare("SELECT * FROM events WHERE id = ?").bind(delivery.event_id).first<EventRow>(),
    db.prepare("SELECT * FROM destinations WHERE id = ?").bind(delivery.destination_id).first<DestinationRow>(),
  ]);
  const attempts = delivery.attempts + 1;
  const now = nowIso();

  if (!eventRow || !destination || (destination.expires_at && destination.expires_at <= now)) {
    const reason = !eventRow ? "event no longer exists" : !destination ? "destination was removed" : "MCP webhook subscription expired";
    await db
      .prepare("UPDATE deliveries SET status = 'dead', attempts = ?, last_error = ?, updated_at = ? WHERE id = ?")
      .bind(attempts, reason, now, deliveryId)
      .run();
    return "dead";
  }

  try {
    const event = await toEvent(db, eventRow);
    const result = await send(runtime, destination, event, deliveryId, eventRow.seq);
    await db
      .prepare(
        `UPDATE deliveries SET status = 'delivered', attempts = ?, last_error = NULL, last_status = ?, result = ?,
           next_attempt_at = NULL, updated_at = ?, delivered_at = ? WHERE id = ?`,
      )
      .bind(attempts, result.status ?? null, result.detail === undefined ? null : JSON.stringify(summarize(result.detail, 2000)), now, now, deliveryId)
      .run();
    return "delivered";
  } catch (cause) {
    const error = errorMessage(cause);
    const status = (cause as { status?: number }).status ?? null;
    if (attempts >= MAX_ATTEMPTS) {
      await db
        .prepare("UPDATE deliveries SET status = 'dead', attempts = ?, last_error = ?, last_status = ?, next_attempt_at = NULL, updated_at = ? WHERE id = ?")
        .bind(attempts, error, status, now, deliveryId)
        .run();
      log("error", "delivery is dead", { deliveryId, destination: destination.type, attempts, error });
      return "dead";
    }
    // Up to 20% early, so retries for an outage do not all land at once.
    const delayMs = Math.round(RETRY_AFTER_SECONDS[attempts - 1]! * 1000 * (1 - Math.random() * 0.2));
    await db
      .prepare("UPDATE deliveries SET status = 'failed', attempts = ?, last_error = ?, last_status = ?, next_attempt_at = ?, updated_at = ? WHERE id = ?")
      .bind(attempts, error, status, new Date(Date.now() + delayMs).toISOString(), now, deliveryId)
      .run();
    await env.DELIVERY_QUEUE.send({ t: "deliver", deliveryId } satisfies QueueMessage, { delaySeconds: Math.ceil(delayMs / 1000) });
    return "failed";
  }
}

class DeliveryError extends Error {
  constructor(
    message: string,
    readonly status?: number,
  ) {
    super(message);
  }
}

interface Sent {
  readonly status?: number;
  readonly detail?: unknown;
}

async function send(runtime: Runtime, destination: DestinationRow, event: SubscriptionEvent, deliveryId: string, seq: number): Promise<Sent> {
  const { env } = runtime;
  const config = JSON.parse(destination.config) as Record<string, any>;
  if (typeof config.binding === "string" && RESERVED_BINDINGS.has(config.binding)) {
    throw new DeliveryError(`"${config.binding}" is one of Subscriptions' own bindings and cannot be a destination`);
  }

  switch (destination.type) {
    case "webhook": {
      const url = assertPublicUrl(String(config.url));
      const body = JSON.stringify({ type: "subscription.event", event });
      const headers: Record<string, string> = { ...(config.headers ?? {}), "content-type": "application/json", "user-agent": "cf-subscriptions/0.1" };
      // The id is the event's delivery to this destination: the same on every retry.
      Object.assign(headers, await signedHeaders(await webhookKey(env, destination.id), deliveryId, body));
      const response = await runtime.fetch(url, { method: "POST", headers, body, redirect: "manual", signal: AbortSignal.timeout(TIMEOUT_MS) });
      await response.body?.cancel().catch(() => undefined);
      if (response.status < 200 || response.status >= 300) throw new DeliveryError(`${url.host} answered ${response.status}`, response.status);
      return { status: response.status };
    }

    case "mcp-webhook": {
      if (!env.SUBSCRIPTIONS_SIGNING_SECRET) throw new DeliveryError("SUBSCRIPTIONS_SIGNING_SECRET is not set, so MCP webhook secrets cannot be unwrapped");
      if (!destination.secret_enc) throw new DeliveryError("MCP webhook destination is missing its signing secret");
      const url = assertPublicUrl(String(config.url));
      const secret = await decryptSecret(env.SUBSCRIPTIONS_SIGNING_SECRET, destination.id, destination.secret_enc);
      const body = JSON.stringify(toMcpOccurrence(String(config.eventName ?? event.subscriptionId), event, seq));
      const headers: Record<string, string> = {
        "content-type": "application/json",
        "user-agent": "cf-subscriptions/0.1",
        "x-mcp-subscription-id": destination.id,
        ...(await signedHeaders(parseSecret(secret), event.id, body)),
      };
      const response = await runtime.fetch(url, { method: "POST", headers, body, redirect: "manual", signal: AbortSignal.timeout(TIMEOUT_MS) });
      await response.body?.cancel().catch(() => undefined);
      if (response.status < 200 || response.status >= 300) throw new DeliveryError(`${url.host} answered ${response.status}`, response.status);
      return { status: response.status };
    }

    case "queue": {
      const queue = binding<Queue>(env, config.binding);
      if (!queue) throw new DeliveryError(`No queue is bound as "${config.binding}"`);
      await queue.send({ type: "subscription.event", event });
      return {};
    }

    case "workflow": {
      const workflow = binding<Workflow>(env, config.binding);
      if (!workflow) throw new DeliveryError(`No workflow is bound as "${config.binding}"`);
      try {
        // The instance id is the event id, so a retried delivery cannot start a second instance.
        const instance = await workflow.create({ id: event.id, params: event });
        return { detail: { instanceId: instance.id } };
      } catch (error) {
        if (/already.?exists/i.test(errorMessage(error))) return { detail: { instanceId: event.id, existing: true } };
        throw error;
      }
    }

    case "agent": {
      const namespace = binding<DurableObjectNamespace>(env, config.binding);
      if (!namespace) throw new DeliveryError(`No Durable Object is bound as "${config.binding}"`);
      const agent = namespace.getByName(String(config.name)) as unknown as Record<string, (...args: Array<unknown>) => Promise<unknown>>;
      const method = String(config.method ?? "onSubscriptionEvent");
      // Instructions travel beside the event, never inside it: event data came from the outside world.
      const receipt = await agent[method]!(event, { prompt: config.prompt, deliveryId });
      return { detail: receipt };
    }

    case "service": {
      const service = binding<Record<string, (...args: Array<unknown>) => Promise<unknown>>>(env, config.binding);
      if (!service) throw new DeliveryError(`No service is bound as "${config.binding}"`);
      return { detail: await service[String(config.method ?? "onSubscriptionEvent")]!(event, { deliveryId }) };
    }

    case "handler": {
      const owner = config.template ? runtime.registry.templates.get(config.template) : runtime.registry.subscriptions.get(config.subscription);
      if (!owner?.onEvent) throw new DeliveryError("The onEvent handler for this subscription is not deployed with this Worker");
      const result = owner.onEvent(event, env);
      const value = Effect.isEffect(result) ? await Effect.runPromise(result as Effect.Effect<unknown, unknown, never>) : await result;
      return { detail: value };
    }
  }
}

async function webhookKey(env: SubscriptionsEnv, destinationId: string): Promise<Uint8Array> {
  if (!env.SUBSCRIPTIONS_SIGNING_SECRET) throw new DeliveryError("SUBSCRIPTIONS_SIGNING_SECRET is not set, so webhooks cannot be signed");
  return deriveKey(env.SUBSCRIPTIONS_SIGNING_SECRET, `destination:${destinationId}`);
}

/** The secret a webhook receiver verifies signatures with. Derived, never stored. */
export async function webhookSecret(env: SubscriptionsEnv, destinationId: string): Promise<string> {
  return formatSecret(await webhookKey(env, destinationId));
}
