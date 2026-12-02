import { Effect } from "effect";
import { Hono } from "hono";
import { MCP_EVENTS_CAPABILITY, MCP_PROTOCOL_VERSION, toMcpOccurrence } from "../core/mcp";
import { encryptSecret, isValidWebhookSecret, parseSecret, signedHeaders } from "../core/sign";
import { assertPublicUrl } from "../core/ssrf";
import type { QueueMessage } from "../core/types";
import { canonical, errorMessage, hex, safeEqual, sha256, stableId } from "../core/util";
import { token } from "./api";
import { attemptDelivery } from "./deliver";
import type { SubscriptionsEnv } from "./env";
import { instantiate, syncIfStale } from "./registry";
import type { Runtime } from "./runtime";
import { migrate } from "./schema";
import { type EventRow, getSubscription, type SubscriptionRow } from "./store";
import { toEvent } from "./subscription-object";

type Context = { Bindings: SubscriptionsEnv; Variables: { runtime: Runtime } };

const DEFAULT_TTL_MS = 24 * 60 * 60 * 1000;
const MIN_TTL_MS = 60_000;
const MAX_TTL_MS = 7 * 24 * 60 * 60 * 1000;
const VERIFY_TIMEOUT_MS = 10_000;
const DEFAULT_POLL_LIMIT = 50;
const MAX_POLL_LIMIT = 200;
const CATCHUP_WEBHOOK_LIMIT = 100;
const EMPTY_OBJECT_SCHEMA = { type: "object", properties: {}, additionalProperties: false } as const;

/** SEP-3415 JSON-RPC error codes. */
const ERR = {
  PARSE_ERROR: -32700,
  INVALID_REQUEST: -32600,
  METHOD_NOT_FOUND: -32601,
  INVALID_PARAMS: -32602,
  INTERNAL_ERROR: -32603,
  HEADER_MISMATCH: -32020,
  NOT_FOUND: -32023,
  UNSUPPORTED: -32026,
  CALLBACK_ENDPOINT: -32027,
} as const;

class McpError extends Error {
  constructor(
    readonly code: number,
    message: string,
    readonly data?: unknown,
    readonly httpStatus: 200 | 400 = 200,
  ) {
    super(message);
  }
}

interface JsonRpcRequest {
  readonly jsonrpc?: unknown;
  readonly id?: string | number | null;
  readonly method?: unknown;
  readonly params?: unknown;
}

/**
 * MCP Events (`io.modelcontextprotocol/events`, SEP-3415) Streamable HTTP endpoint.
 * Exposes deployed subscriptions and templates so any MCP-compatible agent harness can discover
 * them and wake up via poll (`events/poll`), push SSE (`events/stream`), or signed webhooks
 * (`events/subscribe` / `events/unsubscribe`).
 */
export function mcp(makeRuntime: (env: SubscriptionsEnv) => Runtime): Hono<Context> {
  const app = new Hono<Context>();

  app.use("*", async (c, next) => {
    const expected = c.env.SUBSCRIPTIONS_API_TOKEN;
    if (!expected) return c.json({ error: "Set the SUBSCRIPTIONS_API_TOKEN secret to use the MCP endpoint" }, 503);
    if (!(await safeEqual(token(c.req.raw), expected))) return c.json({ error: "Unauthorized" }, 401);
    await migrate(c.env.DB);
    c.set("runtime", makeRuntime(c.env));
    await next();
  });

  app.post("*", async (c) => {
    let body: JsonRpcRequest;
    try {
      body = await c.req.json<JsonRpcRequest>();
    } catch {
      return rpcError(null, ERR.PARSE_ERROR, "Parse error: request body is not valid JSON", undefined, 400);
    }

    if (!body || typeof body !== "object" || Array.isArray(body) || body.jsonrpc !== "2.0" || typeof body.method !== "string") {
      return rpcError(null, ERR.INVALID_REQUEST, "Invalid JSON-RPC 2.0 request", undefined, 400);
    }

    // Notifications carry no `id` and expect no JSON-RPC result payload.
    const isNotification = !("id" in body) || body.id === undefined;
    const id = isNotification ? null : (body.id as string | number | null);
    if (isNotification) return new Response(null, { status: 202, headers: { "mcp-protocol-version": MCP_PROTOCOL_VERSION } });

    const params = asObject(body.params);
    if (body.params !== undefined && !params) {
      return rpcError(id, ERR.INVALID_PARAMS, "Invalid params: expected an object");
    }

    try {
      const runtime = c.var.runtime;
      switch (body.method) {
        case "server/discover":
          return rpcOk(id, {
            resultType: "complete",
            supportedVersions: [MCP_PROTOCOL_VERSION],
            capabilities: { [MCP_EVENTS_CAPABILITY]: {} },
            _meta: {
              "io.modelcontextprotocol/serverInfo": { name: "cf-subscriptions", version: "0.1.0" },
            },
          });

        case "initialize": {
          const requested = typeof params?.protocolVersion === "string" ? params.protocolVersion : MCP_PROTOCOL_VERSION;
          return rpcOk(
            id,
            {
              protocolVersion: requested,
              capabilities: { [MCP_EVENTS_CAPABILITY]: {} },
              serverInfo: { name: "cf-subscriptions", version: "0.1.0" },
            },
            requested,
          );
        }

        case "ping":
          return rpcOk(id, {});

        case "events/list":
          return rpcOk(id, await handleList(runtime));

        case "events/poll":
          assertMcpNameHeader(c.req.raw, params?.name);
          return rpcOk(id, await handlePoll(runtime, params ?? {}));

        case "events/stream":
          assertMcpNameHeader(c.req.raw, params?.name);
          if (id === null) throw new McpError(ERR.INVALID_REQUEST, "events/stream requires a non-null JSON-RPC id");
          return handleStream(runtime, c.req.raw, id, params ?? {});

        case "events/subscribe":
          assertMcpNameHeader(c.req.raw, params?.name);
          return rpcOk(id, await handleSubscribe(runtime, params ?? {}));

        case "events/unsubscribe":
          if (params?.name !== undefined) assertMcpNameHeader(c.req.raw, params.name);
          return rpcOk(id, await handleUnsubscribe(runtime, params ?? {}));

        default:
          return rpcError(id, ERR.METHOD_NOT_FOUND, `Unknown method "${body.method}"`);
      }
    } catch (error) {
      if (error instanceof McpError) {
        return rpcError(id, error.code, error.message, error.data, error.httpStatus);
      }
      return rpcError(id, ERR.INTERNAL_ERROR, errorMessage(error));
    }
  });

  return app;
}

// -- handlers -------------------------------------------------------------------------------

async function handleList(runtime: Runtime): Promise<Record<string, unknown>> {
  await syncIfStale(runtime.env, runtime.registry);
  const events: Array<Record<string, unknown>> = [];
  const seen = new Set<string>();

  for (const template of runtime.registry.templates.values()) {
    seen.add(template.name);
    events.push({
      name: template.name,
      ...(template.description ? { description: template.description } : {}),
      delivery: ["poll", "push", "webhook"],
      inputSchema: template.inputSchema,
      ...(template.payloadSchema ? { payloadSchema: template.payloadSchema } : {}),
    });
  }

  const rows = await runtime.env.DB.prepare(
    "SELECT id, name, kind FROM subscriptions WHERE status = 'active' AND kind != 'template' ORDER BY created_at",
  ).all<Pick<SubscriptionRow, "id" | "name" | "kind">>();

  for (const row of rows.results) {
    if (seen.has(row.name)) continue;
    const def = runtime.registry.subscriptions.get(row.name);
    events.push({
      name: row.name,
      ...(def?.description ? { description: def.description } : {}),
      delivery: ["poll", "push", "webhook"],
      inputSchema: EMPTY_OBJECT_SCHEMA,
      ...(def?.payloadSchema ? { payloadSchema: def.payloadSchema } : {}),
    });
  }

  return { resultType: "complete", events };
}

async function handlePoll(runtime: Runtime, params: Record<string, unknown>): Promise<Record<string, unknown>> {
  const name = requireName(params.name);
  const args = optionalArgs(params.arguments);
  const maxEvents = parseLimit(params.maxEvents, DEFAULT_POLL_LIMIT, MAX_POLL_LIMIT);
  const maxAgeMs = parsePositiveNumber(params.maxAgeMs, "maxAgeMs");
  const cursor = parseCursor(params.cursor);

  const subscription = await resolveTarget(runtime, name, args, { instantiateTemplate: true });
  const db = runtime.env.DB;
  const [head, nextPollMs] = await Promise.all([headSeq(db, subscription.id), suggestedPollMs(db, subscription.id)]);

  // `cursor` omitted or null means "start from now", unless `maxAgeMs` requests a bounded lookback.
  if (cursor === null) {
    if (maxAgeMs === undefined) {
      return { resultType: "complete", events: [], cursor: String(head), truncated: false, hasMore: false, nextPollMs };
    }
    const cutoff = new Date(Date.now() - maxAgeMs).toISOString();
    const [rows, older] = await Promise.all([
      db
        .prepare("SELECT * FROM events WHERE subscription_id = ? AND replay_id IS NULL AND created_at >= ? ORDER BY seq ASC LIMIT ?")
        .bind(subscription.id, cutoff, maxEvents + 1)
        .all<EventRow>(),
      db
        .prepare("SELECT 1 AS hit FROM events WHERE subscription_id = ? AND replay_id IS NULL AND created_at < ? LIMIT 1")
        .bind(subscription.id, cutoff)
        .first<{ hit: number }>(),
    ]);
    const hasMore = rows.results.length > maxEvents;
    const page = rows.results.slice(0, maxEvents);
    const events = await Promise.all(page.map(async (row) => toMcpOccurrence(name, await toEvent(db, row), row.seq)));
    const nextCursor = page.length > 0 ? page[page.length - 1]!.seq : head;
    return { resultType: "complete", events, cursor: String(nextCursor), truncated: Boolean(older), hasMore, nextPollMs };
  }

  // Client provided an explicit cursor.
  const cutoff = maxAgeMs === undefined ? undefined : new Date(Date.now() - maxAgeMs).toISOString();
  const staleFutureCursor = cursor > head;
  const effectiveAfter = staleFutureCursor ? head : cursor;

  const [rows, skipped] = await Promise.all([
    db
      .prepare(
        `SELECT * FROM events WHERE subscription_id = ? AND replay_id IS NULL AND seq > ? ${cutoff ? "AND created_at >= ?" : ""} ORDER BY seq ASC LIMIT ?`,
      )
      .bind(...(cutoff ? [subscription.id, effectiveAfter, cutoff, maxEvents + 1] : [subscription.id, effectiveAfter, maxEvents + 1]))
      .all<EventRow>(),
    cutoff
      ? db
          .prepare("SELECT 1 AS hit FROM events WHERE subscription_id = ? AND replay_id IS NULL AND seq > ? AND created_at < ? LIMIT 1")
          .bind(subscription.id, effectiveAfter, cutoff)
          .first<{ hit: number }>()
      : Promise.resolve(null),
  ]);

  const hasMore = rows.results.length > maxEvents;
  const page = rows.results.slice(0, maxEvents);
  const events = await Promise.all(page.map(async (row) => toMcpOccurrence(name, await toEvent(db, row), row.seq)));
  const nextCursor = page.length > 0 ? page[page.length - 1]!.seq : Math.max(effectiveAfter, head);
  return {
    resultType: "complete",
    events,
    cursor: String(nextCursor),
    truncated: staleFutureCursor || Boolean(skipped),
    hasMore,
    nextPollMs,
  };
}

async function handleStream(runtime: Runtime, request: Request, rpcId: string | number, params: Record<string, unknown>): Promise<Response> {
  const name = requireName(params.name);
  const args = optionalArgs(params.arguments);
  const cursor = parseCursor(params.cursor);
  const maxAgeMs = parsePositiveNumber(params.maxAgeMs, "maxAgeMs");
  const requestedHeartbeat = parsePositiveNumber(params.heartbeatMs, "heartbeatMs");
  const heartbeatMs = Math.min(60_000, Math.max(100, requestedHeartbeat ?? 15_000));

  const subscription = await resolveTarget(runtime, name, args, { instantiateTemplate: true });
  const db = runtime.env.DB;
  const head = await headSeq(db, subscription.id);

  let afterSeq: number;
  let truncated = false;
  let cutoff: string | undefined;

  if (cursor === null) {
    if (maxAgeMs === undefined) {
      afterSeq = head;
    } else {
      cutoff = new Date(Date.now() - maxAgeMs).toISOString();
      const older = await db
        .prepare("SELECT COALESCE(MAX(seq), 0) AS seq FROM events WHERE subscription_id = ? AND replay_id IS NULL AND created_at < ?")
        .bind(subscription.id, cutoff)
        .first<{ seq: number }>();
      afterSeq = older?.seq ?? 0;
      truncated = afterSeq > 0;
    }
  } else {
    truncated = cursor > head;
    afterSeq = truncated ? head : cursor;
    if (maxAgeMs !== undefined) {
      cutoff = new Date(Date.now() - maxAgeMs).toISOString();
      const skipped = await db
        .prepare("SELECT 1 AS hit FROM events WHERE subscription_id = ? AND replay_id IS NULL AND seq > ? AND created_at < ? LIMIT 1")
        .bind(subscription.id, afterSeq, cutoff)
        .first<{ hit: number }>();
      if (skipped) truncated = true;
    }
  }

  const target = new URL("https://subscription.internal/mcp-stream");
  target.searchParams.set("mode", "mcp");
  target.searchParams.set("subscription", subscription.id);
  target.searchParams.set("eventName", name);
  target.searchParams.set("rpcId", JSON.stringify(rpcId));
  target.searchParams.set("cursor", String(afterSeq));
  target.searchParams.set("truncated", truncated ? "1" : "0");
  target.searchParams.set("heartbeatMs", String(heartbeatMs));
  if (cutoff) target.searchParams.set("cutoff", cutoff);

  return runtime.env.SUBSCRIPTION.getByName(subscription.id).fetch(new Request(target, { method: "GET", signal: request.signal }));
}

async function handleSubscribe(runtime: Runtime, params: Record<string, unknown>): Promise<Record<string, unknown>> {
  const { env } = runtime;
  if (!env.SUBSCRIPTIONS_SIGNING_SECRET) {
    throw new McpError(ERR.INTERNAL_ERROR, "SUBSCRIPTIONS_SIGNING_SECRET must be set to register MCP webhook subscriptions");
  }

  const name = requireName(params.name);
  const args = optionalArgs(params.arguments);
  const delivery = asObject(params.delivery);
  if (!delivery) throw new McpError(ERR.INVALID_PARAMS, "Invalid params: delivery object is required");
  if (delivery.mode !== "webhook") {
    throw new McpError(ERR.UNSUPPORTED, `Unsupported delivery mode "${String(delivery.mode)}" for events/subscribe; expected "webhook"`);
  }
  const url = parseHttpsCallbackUrl(delivery.url);
  if (!isValidWebhookSecret(delivery.secret)) {
    throw new McpError(ERR.INVALID_PARAMS, 'Invalid params: delivery.secret must be a "whsec_" base64 secret of at least 16 bytes');
  }
  const cursor = parseCursor(params.cursor);
  const maxAgeMs = parsePositiveNumber(params.maxAgeMs, "maxAgeMs");
  const requestedTtl = parsePositiveNumber(params.ttlMs, "ttlMs");
  const ttlMs = Math.min(MAX_TTL_MS, Math.max(MIN_TTL_MS, requestedTtl ?? DEFAULT_TTL_MS));

  const subscription = await resolveTarget(runtime, name, args, { instantiateTemplate: true });
  const normalizedUrl = url.toString();
  const destinationId = await stableId("dst", subscription.id, "mcp", "mcp-webhook", canonical({ url: normalizedUrl }));

  // SEP-3415 endpoint verification handshake before activating or refreshing the subscription.
  await verifyWebhookEndpoint(runtime, url, delivery.secret, destinationId);

  const nowMs = Date.now();
  const now = new Date(nowMs).toISOString();
  const expiresAt = new Date(nowMs + ttlMs).toISOString();
  const refreshBefore = new Date(nowMs + Math.round(ttlMs * 0.8)).toISOString();
  const encryptedSecret = await encryptSecret(env.SUBSCRIPTIONS_SIGNING_SECRET, destinationId, delivery.secret);
  const config = JSON.stringify({ url: normalizedUrl, eventName: name });

  await env.DB.prepare(
    `INSERT INTO destinations (id, subscription_id, type, config, origin, status, expires_at, secret_enc, created_at)
     VALUES (?, ?, 'mcp-webhook', ?, 'mcp', 'active', ?, ?, ?)
     ON CONFLICT (id) DO UPDATE SET
       config = excluded.config,
       status = 'active',
       expires_at = excluded.expires_at,
       secret_enc = excluded.secret_enc`,
  )
    .bind(destinationId, subscription.id, config, expiresAt, encryptedSecret, now)
    .run();

  // Optional catch-up when the client supplies a cursor or maxAgeMs lookback.
  const head = await headSeq(env.DB, subscription.id);
  let truncated = false;
  let effectiveCursor = head;

  if (cursor !== null || maxAgeMs !== undefined) {
    const cutoff = maxAgeMs === undefined ? undefined : new Date(nowMs - maxAgeMs).toISOString();
    const staleFutureCursor = cursor !== null && cursor > head;
    const afterSeq = cursor === null ? 0 : staleFutureCursor ? head : cursor;
    truncated = staleFutureCursor;

    const [missed, skipped] = await Promise.all([
      env.DB.prepare(
        `SELECT id, seq FROM events WHERE subscription_id = ? AND replay_id IS NULL AND seq > ? ${cutoff ? "AND created_at >= ?" : ""} ORDER BY seq ASC LIMIT ?`,
      )
        .bind(...(cutoff ? [subscription.id, afterSeq, cutoff, CATCHUP_WEBHOOK_LIMIT + 1] : [subscription.id, afterSeq, CATCHUP_WEBHOOK_LIMIT + 1]))
        .all<{ id: string; seq: number }>(),
      cutoff
        ? env.DB.prepare("SELECT 1 AS hit FROM events WHERE subscription_id = ? AND replay_id IS NULL AND seq > ? AND created_at < ? LIMIT 1")
            .bind(subscription.id, afterSeq, cutoff)
            .first<{ hit: number }>()
        : Promise.resolve(null),
    ]);

    if (skipped || missed.results.length > CATCHUP_WEBHOOK_LIMIT) truncated = true;
    const toDeliver = missed.results.slice(0, CATCHUP_WEBHOOK_LIMIT);
    if (toDeliver.length > 0) {
      effectiveCursor = toDeliver[toDeliver.length - 1]!.seq;
      const deliveryIds: Array<string> = [];
      const statements: Array<D1PreparedStatement> = [];
      for (const row of toDeliver) {
        const deliveryId = await stableId("dlv", row.id, destinationId);
        deliveryIds.push(deliveryId);
        statements.push(
          env.DB.prepare(
            `INSERT INTO deliveries (id, event_id, destination_id, subscription_id, status, next_attempt_at, created_at, updated_at)
             VALUES (?, ?, ?, ?, 'pending', ?, ?, ?) ON CONFLICT (id) DO NOTHING`,
          ).bind(deliveryId, row.id, destinationId, subscription.id, now, now, now),
        );
      }
      await env.DB.batch(statements);
      // First attempt runs immediately so catch-up events arrive promptly; failures retry via DELIVERY_QUEUE.
      await Promise.all(
        deliveryIds.map((deliveryId) =>
          attemptDelivery(runtime, deliveryId).catch(() =>
            env.DELIVERY_QUEUE.send({ t: "deliver", deliveryId } satisfies QueueMessage).catch(() => undefined),
          ),
        ),
      );
    }
  }

  return {
    resultType: "complete",
    id: destinationId,
    refreshBefore,
    cursor: String(effectiveCursor),
    truncated,
  };
}

async function handleUnsubscribe(runtime: Runtime, params: Record<string, unknown>): Promise<Record<string, unknown>> {
  const db = runtime.env.DB;
  let destinationId: string;

  if (typeof params.id === "string" && params.id.length > 0 && params.name === undefined) {
    destinationId = params.id;
  } else {
    const name = requireName(params.name);
    const args = optionalArgs(params.arguments);
    const delivery = asObject(params.delivery);
    if (!delivery || typeof delivery.url !== "string") {
      throw new McpError(ERR.INVALID_PARAMS, "Invalid params: delivery.url is required");
    }
    let normalizedUrl: string;
    try {
      normalizedUrl = new URL(delivery.url).toString();
    } catch {
      throw new McpError(ERR.INVALID_PARAMS, "Invalid params: delivery.url must be a valid URL");
    }
    const subscription = await resolveTarget(runtime, name, args, { instantiateTemplate: false, allowPaused: true });
    destinationId = await stableId("dst", subscription.id, "mcp", "mcp-webhook", canonical({ url: normalizedUrl }));
  }

  const result = await db.prepare("DELETE FROM destinations WHERE id = ? AND origin = 'mcp'").bind(destinationId).run();
  if (result.meta.changes === 0) throw new McpError(ERR.NOT_FOUND, "No active MCP webhook subscription matched");
  return { resultType: "complete" };
}

// -- verification handshake -----------------------------------------------------------------

async function verifyWebhookEndpoint(runtime: Runtime, url: URL, secret: string, subscriptionId: string): Promise<void> {
  const challenge = hex(crypto.getRandomValues(new Uint8Array(16)));
  const messageId = `msg_verification_${hex(crypto.getRandomValues(new Uint8Array(12)))}`;
  const body = JSON.stringify({ type: "verification", challenge });
  const headers: Record<string, string> = {
    "content-type": "application/json",
    "user-agent": "cf-subscriptions/0.1",
    "x-mcp-subscription-id": subscriptionId,
    ...(await signedHeaders(parseSecret(secret), messageId, body)),
  };

  let response: Response;
  try {
    response = await runtime.fetch(url, {
      method: "POST",
      headers,
      body,
      redirect: "manual",
      signal: AbortSignal.timeout(VERIFY_TIMEOUT_MS),
    });
  } catch (error) {
    const timedOut = error instanceof Error && (error.name === "TimeoutError" || error.name === "AbortError");
    throw new McpError(ERR.CALLBACK_ENDPOINT, `Callback verification failed: ${errorMessage(error)}`, {
      reason: timedOut ? "timeout" : "connection_refused",
    });
  }

  if (response.status < 200 || response.status >= 300) {
    await response.body?.cancel().catch(() => undefined);
    const reason = response.status >= 500 ? "http_5xx" : "http_4xx";
    throw new McpError(ERR.CALLBACK_ENDPOINT, `Callback endpoint answered ${response.status} to verification challenge`, {
      reason,
      status: response.status,
    });
  }

  let echoed: unknown;
  try {
    echoed = await response.json();
  } catch {
    throw new McpError(ERR.CALLBACK_ENDPOINT, "Callback endpoint did not return JSON with the verification challenge", {
      reason: "challenge_failed",
    });
  }

  const given = echoed && typeof echoed === "object" ? (echoed as Record<string, unknown>).challenge : undefined;
  if (typeof given !== "string" || !(await safeEqual(given, challenge))) {
    throw new McpError(ERR.CALLBACK_ENDPOINT, "Callback endpoint echoed an incorrect verification challenge", {
      reason: "challenge_failed",
    });
  }
}

// -- target resolution & validation ---------------------------------------------------------

async function resolveTarget(
  runtime: Runtime,
  name: string,
  args: Record<string, unknown> | undefined,
  options: { instantiateTemplate: boolean; allowPaused?: boolean },
): Promise<SubscriptionRow> {
  await syncIfStale(runtime.env, runtime.registry);

  const template = runtime.registry.templates.get(name);
  if (template) {
    const input = args ?? {};
    const decoded = await Effect.runPromise(template.decode(input)).catch((error) => {
      throw new McpError(ERR.INVALID_PARAMS, `Invalid arguments for "${name}": ${errorMessage(error)}`);
    });
    const instanceName = `${name}-${(await sha256(canonical(decoded))).slice(0, 10)}`;
    if (!options.instantiateTemplate) {
      const existing = await getSubscription(runtime.env.DB, instanceName);
      if (!existing) throw new McpError(ERR.NOT_FOUND, `No active subscription for "${name}" with those arguments`);
      return existing;
    }
    const saved = await instantiate(runtime.env, runtime.registry, name, decoded, instanceName);
    return saved.subscription;
  }

  const subscription = await getSubscription(runtime.env.DB, name);
  if (!subscription || (!options.allowPaused && subscription.status !== "active")) {
    throw new McpError(ERR.NOT_FOUND, `Unknown event "${name}"`);
  }
  if (args && Object.keys(args).length > 0) {
    throw new McpError(ERR.INVALID_PARAMS, `Event "${name}" does not accept subscription arguments`);
  }
  return subscription;
}

function assertMcpNameHeader(request: Request, name: unknown): void {
  const header = request.headers.get("mcp-name");
  if (header !== null && (typeof name !== "string" || header !== name)) {
    throw new McpError(ERR.HEADER_MISMATCH, `Mcp-Name header "${header}" does not match params.name`, undefined, 400);
  }
}

function asObject(value: unknown): Record<string, unknown> | undefined {
  return value && typeof value === "object" && !Array.isArray(value) ? (value as Record<string, unknown>) : undefined;
}

function requireName(value: unknown): string {
  if (typeof value !== "string" || value.trim() === "") {
    throw new McpError(ERR.INVALID_PARAMS, "Invalid params: name must be a non-empty string");
  }
  return value;
}

function optionalArgs(value: unknown): Record<string, unknown> | undefined {
  if (value === undefined) return undefined;
  const obj = asObject(value);
  if (!obj) throw new McpError(ERR.INVALID_PARAMS, "Invalid params: arguments must be an object");
  return obj;
}

function parseCursor(value: unknown): number | null {
  if (value === undefined || value === null) return null;
  if (typeof value !== "string" || !/^\d+$/.test(value)) {
    throw new McpError(ERR.INVALID_PARAMS, "Invalid params: cursor must be a non-negative integer string or null");
  }
  const n = Number(value);
  if (!Number.isSafeInteger(n) || n < 0) throw new McpError(ERR.INVALID_PARAMS, "Invalid params: cursor out of range");
  return n;
}

function parsePositiveNumber(value: unknown, field: string): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) {
    throw new McpError(ERR.INVALID_PARAMS, `Invalid params: ${field} must be a positive number`);
  }
  return Math.floor(value);
}

function parseLimit(value: unknown, fallback: number, max: number): number {
  const n = parsePositiveNumber(value, "maxEvents");
  return n === undefined ? fallback : Math.min(max, Math.max(1, n));
}

function parseHttpsCallbackUrl(value: unknown): URL {
  if (typeof value !== "string" || value.trim() === "") {
    throw new McpError(ERR.INVALID_PARAMS, "Invalid params: delivery.url must be an HTTPS URL");
  }
  let url: URL;
  try {
    url = assertPublicUrl(value);
  } catch (error) {
    throw new McpError(ERR.INVALID_PARAMS, errorMessage(error));
  }
  if (url.protocol !== "https:") {
    throw new McpError(ERR.INVALID_PARAMS, "Invalid params: delivery.url must use https");
  }
  return url;
}

async function headSeq(db: D1Database, subscriptionId: string): Promise<number> {
  const row = await db
    .prepare("SELECT COALESCE(MAX(seq), 0) AS head FROM events WHERE subscription_id = ? AND replay_id IS NULL")
    .bind(subscriptionId)
    .first<{ head: number }>();
  return row?.head ?? 0;
}

async function suggestedPollMs(db: D1Database, subscriptionId: string): Promise<number> {
  const row = await db
    .prepare("SELECT MIN(cadence_ms) AS cadence FROM subscription_sources WHERE subscription_id = ? AND cadence_ms IS NOT NULL")
    .bind(subscriptionId)
    .first<{ cadence: number | null }>();
  if (!row?.cadence) return 15_000;
  return Math.min(60_000, Math.max(5_000, row.cadence));
}

function rpcOk(id: string | number | null, result: unknown, version = MCP_PROTOCOL_VERSION): Response {
  return Response.json(
    { jsonrpc: "2.0", id, result },
    { status: 200, headers: { "mcp-protocol-version": version } },
  );
}

function rpcError(id: string | number | null, code: number, message: string, data?: unknown, status: 200 | 400 = 200): Response {
  const error: Record<string, unknown> = { code, message };
  if (data !== undefined) error.data = data;
  return Response.json(
    { jsonrpc: "2.0", id, error },
    { status, headers: { "mcp-protocol-version": MCP_PROTOCOL_VERSION } },
  );
}
