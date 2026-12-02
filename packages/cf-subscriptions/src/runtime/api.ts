import { Hono } from "hono";
import { deriveKey, formatSecret } from "../core/sign";
import { assertPublicUrl } from "../core/ssrf";
import type { DestinationSpec, QueueMessage } from "../core/types";
import { canonical, errorMessage, nowIso, safeEqual, stableId, UserError } from "../core/util";
import { attemptDelivery, RESERVED_BINDINGS, webhookSecret } from "./deliver";
import type { SubscriptionsEnv } from "./env";
import { ensureStream, type PushedObservation, receivePush, receiveWebhook } from "./ingest";
import { hydrate } from "./observations";
import { deleteSubscription, instantiate, savePlan, setStatus, sourceId, sync } from "./registry";
import { createReplay, getReplay, type ReplayRequest, type ReplayRow, runReplay } from "./replay";
import type { Runtime } from "./runtime";
import { migrate } from "./schema";
import {
  type DeliveryRow,
  type DestinationRow,
  envelope,
  type EventRow,
  getObservation,
  getSubscription,
  type ObservationRow,
  type RunRow,
  type SourceRow,
  type SubscriptionRow,
  type VersionRow,
} from "./store";
import { toEvent } from "./subscription-object";

type Context = { Bindings: SubscriptionsEnv; Variables: { runtime: Runtime } };

const DESTINATION_TYPES = new Set(["webhook", "queue", "workflow", "agent", "service"]);

function limitOf(value: string | undefined, fallback = 50, max = 200): number {
  const n = Number(value);
  return Number.isFinite(n) && n > 0 ? Math.min(max, Math.floor(n)) : fallback;
}

export function token(request: Request): string {
  const header = request.headers.get("authorization") ?? "";
  if (header.toLowerCase().startsWith("bearer ")) return header.slice(7).trim();
  // A WebSocket opened by a browser, or by Node, cannot set headers. It offers the token as a subprotocol instead.
  const offered = (request.headers.get("sec-websocket-protocol") ?? "").split(",").map((p) => p.trim());
  const bearer = offered.find((p) => p.startsWith("bearer."));
  if (bearer) {
    try {
      return atob(bearer.slice(7).replace(/-/g, "+").replace(/_/g, "/"));
    } catch {
      return "";
    }
  }
  const cookie = /(?:^|;\s*)subscriptions_token=([^;]+)/.exec(request.headers.get("cookie") ?? "");
  return cookie ? decodeURIComponent(cookie[1]!) : "";
}

/** The management API. Everything the dashboard shows comes from here. */
export function api(makeRuntime: (env: SubscriptionsEnv) => Runtime): Hono<Context> {
  const app = new Hono<Context>();

  app.onError((error, c) => {
    const message = errorMessage(error);
    if (error instanceof UserError) return c.json({ error: message }, error.status);
    if (error instanceof SyntaxError) return c.json({ error: "The request body is not valid JSON" }, 400);
    console.error(JSON.stringify({ message: "api error", path: c.req.path, error: message }));
    return c.json({ error: message }, 500);
  });

  // Webhook ingestion authenticates per source, by signature, so it sits outside the bearer check.
  app.post("/in/webhook/:name", (c) => receiveWebhook(c.env, c.req.param("name"), c.req.raw));

  app.use("/v1/*", async (c, next) => {
    const expected = c.env.SUBSCRIPTIONS_API_TOKEN;
    if (!expected) return c.json({ error: "Set the SUBSCRIPTIONS_API_TOKEN secret to use the API" }, 503);
    if (!(await safeEqual(token(c.req.raw), expected))) return c.json({ error: "Unauthorized" }, 401);
    await migrate(c.env.DB);
    c.set("runtime", makeRuntime(c.env));
    await next();
  });

  const subscriptionOr404 = async (db: D1Database, id: string): Promise<SubscriptionRow> => {
    const subscription = await getSubscription(db, id);
    if (!subscription) throw new UserError(`No subscription "${id}"`, 404);
    return subscription;
  };

  // -- deployment ---------------------------------------------------------------------------

  app.post("/v1/sync", async (c) => c.json(await sync(c.env, c.var.runtime.registry)));

  app.get("/v1/templates", (c) => c.json({ templates: [...c.var.runtime.registry.templates.keys()] }));

  app.post("/v1/templates/:name/instances", async (c) => {
    const body = await c.req.json<{ input: unknown; name?: string }>();
    const saved = await instantiate(c.env, c.var.runtime.registry, c.req.param("name"), body.input, body.name);
    return c.json({ id: saved.subscription.id, name: saved.subscription.name, version: saved.version.version }, saved.created ? 201 : 200);
  });

  // -- subscriptions ------------------------------------------------------------------------

  app.get("/v1/subscriptions", async (c) => {
    const rows = await c.env.DB.prepare(
      `SELECT s.*, v.version,
         (SELECT COUNT(*) FROM subscription_sources ss WHERE ss.subscription_id = s.id) AS sources,
         (SELECT COUNT(*) FROM destinations d WHERE d.subscription_id = s.id) AS destinations,
         (SELECT COUNT(*) FROM events e WHERE e.subscription_id = s.id AND e.replay_id IS NULL) AS events,
         (SELECT MAX(created_at) FROM events e WHERE e.subscription_id = s.id AND e.replay_id IS NULL) AS last_event_at
       FROM subscriptions s LEFT JOIN subscription_versions v ON v.id = s.active_version_id ORDER BY s.created_at`,
    ).all();
    return c.json({ subscriptions: rows.results });
  });

  app.post("/v1/subscriptions", async (c) => {
    const body = await c.req.json<{ name?: string; plan?: unknown }>();
    if (!body.name || !/^[a-z0-9][a-z0-9._-]{0,62}$/i.test(body.name)) throw new UserError("Invalid name: use letters, digits, dots, dashes and underscores");
    const saved = await savePlan(c.env, body.name, body.plan);
    return c.json({ id: saved.subscription.id, name: saved.subscription.name, version: saved.version.version }, saved.created ? 201 : 200);
  });

  app.get("/v1/subscriptions/:id", async (c) => {
    const db = c.env.DB;
    const subscription = await subscriptionOr404(db, c.req.param("id"));
    const [version, sources, destinations, versions, funnel] = await Promise.all([
      subscription.active_version_id ? db.prepare("SELECT * FROM subscription_versions WHERE id = ?").bind(subscription.active_version_id).first<VersionRow>() : null,
      db.prepare("SELECT s.*, ss.cadence_ms FROM subscription_sources ss JOIN sources s ON s.id = ss.source_id WHERE ss.subscription_id = ?").bind(subscription.id).all<SourceRow>(),
      db
        .prepare("SELECT id, subscription_id, type, config, origin, status, expires_at, created_at FROM destinations WHERE subscription_id = ? ORDER BY created_at")
        .bind(subscription.id)
        .all<DestinationRow>(),
      db.prepare("SELECT id, version, created_at, handler_ref FROM subscription_versions WHERE subscription_id = ? ORDER BY version DESC LIMIT 20").bind(subscription.id).all(),
      stepFunnel(db, subscription.id, subscription.active_version_id),
    ]);
    return c.json({
      subscription,
      version: version && { ...version, plan: version.plan ? JSON.parse(version.plan) : null, sources: JSON.parse(version.sources), steps: JSON.parse(version.steps) },
      sources: sources.results.map((s) => ({ ...s, config: JSON.parse(s.config) })),
      destinations: destinations.results.map((d) => ({ ...d, config: JSON.parse(d.config) })),
      versions: versions.results,
      funnel,
    });
  });

  app.put("/v1/subscriptions/:id", async (c) => {
    const subscription = await subscriptionOr404(c.env.DB, c.req.param("id"));
    if (subscription.kind !== "plan") throw new UserError("Only plan-defined subscriptions can be changed through the API; change code-defined subscriptions by deploying");
    const body = await c.req.json<{ plan?: unknown }>();
    const saved = await savePlan(c.env, subscription.name, body.plan);
    return c.json({ id: saved.subscription.id, name: saved.subscription.name, version: saved.version.version, changed: saved.created });
  });

  app.post("/v1/subscriptions/:id/pause", async (c) => {
    const subscription = await subscriptionOr404(c.env.DB, c.req.param("id"));
    await setStatus(c.env, subscription.id, "paused");
    return c.json({ id: subscription.id, status: "paused" });
  });

  app.post("/v1/subscriptions/:id/resume", async (c) => {
    const subscription = await subscriptionOr404(c.env.DB, c.req.param("id"));
    await setStatus(c.env, subscription.id, "active");
    return c.json({ id: subscription.id, status: "active" });
  });

  app.delete("/v1/subscriptions/:id", async (c) => {
    const subscription = await subscriptionOr404(c.env.DB, c.req.param("id"));
    await deleteSubscription(c.env, subscription.id);
    return c.json({ deleted: subscription.id });
  });

  // -- operators ----------------------------------------------------------------------------

  // Requests to a remote operator are signed with a key derived for its origin. This is how the
  // endpoint's owner gets the secret to verify them with.
  app.get("/v1/operators/secret", async (c) => {
    if (!c.env.SUBSCRIPTIONS_SIGNING_SECRET) throw new UserError("Set the SUBSCRIPTIONS_SIGNING_SECRET secret to sign operator requests");
    const origin = assertPublicUrl(c.req.query("url") ?? "").origin;
    return c.json({ origin, secret: formatSecret(await deriveKey(c.env.SUBSCRIPTIONS_SIGNING_SECRET, `operator:${origin}`)) });
  });

  // -- destinations -------------------------------------------------------------------------

  app.post("/v1/subscriptions/:id/destinations", async (c) => {
    const subscription = await subscriptionOr404(c.env.DB, c.req.param("id"));
    const spec = await c.req.json<DestinationSpec>();
    if (!DESTINATION_TYPES.has(spec?.type) || typeof spec.config !== "object" || spec.config === null) throw new UserError("Invalid destination");
    if (spec.type === "webhook") assertPublicUrl(String(spec.config.url));
    else if (typeof spec.config.binding !== "string") throw new UserError("Invalid destination: a binding name is required");
    else if (RESERVED_BINDINGS.has(spec.config.binding)) throw new UserError(`Invalid destination: "${spec.config.binding}" is one of Subscriptions' own bindings`);
    const id = await stableId("dst", subscription.id, "api", spec.type, canonical(spec.config));
    await c.env.DB.prepare("INSERT INTO destinations (id, subscription_id, type, config, origin, created_at) VALUES (?, ?, ?, ?, 'api', ?) ON CONFLICT (id) DO NOTHING")
      .bind(id, subscription.id, spec.type, JSON.stringify(spec.config), nowIso())
      .run();
    // The signing secret is derived, so it can be shown again later; it is never stored.
    const secret = spec.type === "webhook" && c.env.SUBSCRIPTIONS_SIGNING_SECRET ? await webhookSecret(c.env, id) : undefined;
    return c.json({ id, type: spec.type, secret }, 201);
  });

  app.delete("/v1/destinations/:id", async (c) => {
    const result = await c.env.DB.prepare("DELETE FROM destinations WHERE id = ? AND origin IN ('api', 'mcp')").bind(c.req.param("id")).run();
    if (result.meta.changes === 0) throw new UserError("No destination with that id was created through the API or MCP", 404);
    return c.json({ deleted: c.req.param("id") });
  });

  // -- events, runs, deliveries -------------------------------------------------------------

  app.get("/v1/subscriptions/:id/events", async (c) => {
    const subscription = await subscriptionOr404(c.env.DB, c.req.param("id"));
    const live = c.req.header("upgrade")?.toLowerCase() === "websocket" || (c.req.header("accept") ?? "").includes("text/event-stream");
    if (live) {
      // The subscription's Durable Object holds the connection: it is where new events are announced.
      const url = new URL(c.req.url);
      url.searchParams.set("subscription", subscription.id);
      return c.env.SUBSCRIPTION.getByName(subscription.id).fetch(new Request(url, c.req.raw));
    }
    const cursor = Number(c.req.query("cursor") ?? 0) || 0;
    const replay = c.req.query("replay");
    const rows = await c.env.DB.prepare(
      `SELECT * FROM events WHERE subscription_id = ? AND seq > ? AND ${replay ? "replay_id = ?" : "replay_id IS NULL"} ORDER BY seq ${cursor ? "ASC" : "DESC"} LIMIT ?`,
    )
      .bind(...(replay ? [subscription.id, cursor, replay] : [subscription.id, cursor]), limitOf(c.req.query("limit")))
      .all<EventRow>();
    const events = await Promise.all(rows.results.map(async (row) => ({ seq: row.seq, runId: row.run_id, ...(await toEvent(c.env.DB, row)) })));
    return c.json({ events, cursor: Math.max(cursor, ...rows.results.map((r) => r.seq)) });
  });

  app.get("/v1/events/:id", async (c) => {
    const row = await c.env.DB.prepare("SELECT * FROM events WHERE id = ?").bind(c.req.param("id")).first<EventRow>();
    if (!row) throw new UserError(`No event "${c.req.param("id")}"`, 404);
    const deliveries = await c.env.DB.prepare(
      "SELECT d.*, t.type AS destination_type FROM deliveries d LEFT JOIN destinations t ON t.id = d.destination_id WHERE d.event_id = ? ORDER BY d.created_at",
    )
      .bind(row.id)
      .all<DeliveryRow>();
    return c.json({ event: { seq: row.seq, runId: row.run_id, replayId: row.replay_id, ...(await toEvent(c.env.DB, row)) }, deliveries: deliveries.results });
  });

  app.get("/v1/subscriptions/:id/runs", async (c) => {
    const subscription = await subscriptionOr404(c.env.DB, c.req.param("id"));
    const status = c.req.query("status");
    const replay = c.req.query("replay");
    const rows = await c.env.DB.prepare(
      `SELECT id, observation_id, subscription_version_id, status, reason, error, attempts, tokens, started_at, duration_ms FROM runs
       WHERE subscription_id = ? AND ${replay ? "replay_id = ?" : "replay_id IS NULL"} ${status ? "AND status = ?" : ""}
       ORDER BY started_at DESC LIMIT ?`,
    )
      .bind(...[subscription.id, ...(replay ? [replay] : []), ...(status ? [status] : []), limitOf(c.req.query("limit"))])
      .all();
    return c.json({ runs: rows.results });
  });

  app.get("/v1/runs/:id", async (c) => {
    const run = await c.env.DB.prepare("SELECT * FROM runs WHERE id = ?").bind(c.req.param("id")).first<RunRow>();
    if (!run) throw new UserError(`No run "${c.req.param("id")}"`, 404);
    const [observation, events] = await Promise.all([
      getObservation(c.env.DB, run.observation_id),
      c.env.DB.prepare("SELECT id, seq, created_at, data, decision FROM events WHERE run_id = ?").bind(run.id).all<EventRow>(),
    ]);
    return c.json({
      run: { ...run, steps: JSON.parse(run.steps) },
      observation: observation && envelope(observation),
      events: events.results.map((e) => ({ ...e, data: JSON.parse(e.data), decision: e.decision ? JSON.parse(e.decision) : null })),
    });
  });

  app.get("/v1/deliveries", async (c) => {
    const subscription = c.req.query("subscription");
    const status = c.req.query("status");
    const subscriptionId = subscription ? (await subscriptionOr404(c.env.DB, subscription)).id : undefined;
    const rows = await c.env.DB.prepare(
      `SELECT d.*, t.type AS destination_type FROM deliveries d LEFT JOIN destinations t ON t.id = d.destination_id
       WHERE 1 = 1 ${subscriptionId ? "AND d.subscription_id = ?" : ""} ${status ? "AND d.status = ?" : ""} ORDER BY d.created_at DESC LIMIT ?`,
    )
      .bind(...[...(subscriptionId ? [subscriptionId] : []), ...(status ? [status] : []), limitOf(c.req.query("limit"))])
      .all();
    return c.json({ deliveries: rows.results });
  });

  app.post("/v1/deliveries/:id/retry", async (c) => {
    const id = c.req.param("id");
    const result = await c.env.DB.prepare("UPDATE deliveries SET status = 'pending', attempts = 0, next_attempt_at = ?, updated_at = ? WHERE id = ? AND status != 'delivered'")
      .bind(nowIso(), nowIso(), id)
      .run();
    if (result.meta.changes === 0) throw new UserError("No undelivered delivery with that id", 404);
    return c.json({ id, status: await attemptDelivery(c.var.runtime, id) });
  });

  // -- sources and observations -------------------------------------------------------------

  app.get("/v1/sources", async (c) => {
    const rows = await c.env.DB.prepare(
      `SELECT s.*, (SELECT COUNT(*) FROM subscription_sources ss JOIN subscriptions sub ON sub.id = ss.subscription_id AND sub.status = 'active' WHERE ss.source_id = s.id) AS subscriptions,
              (SELECT COUNT(*) FROM observations o WHERE o.source_id = s.id) AS observations
       FROM sources s ORDER BY s.created_at`,
    ).all<SourceRow>();
    return c.json({ sources: rows.results.map((s) => ({ ...s, config: JSON.parse(s.config) })) });
  });

  app.get("/v1/sources/:id", async (c) => {
    const source = await c.env.DB.prepare("SELECT * FROM sources WHERE id = ?").bind(c.req.param("id")).first<SourceRow>();
    if (!source) throw new UserError(`No source "${c.req.param("id")}"`, 404);
    const [subscriptions, poller, connection] = await Promise.all([
      c.env.DB.prepare("SELECT sub.id, sub.name, sub.status, ss.cadence_ms FROM subscription_sources ss JOIN subscriptions sub ON sub.id = ss.subscription_id WHERE ss.source_id = ?").bind(source.id).all(),
      // Live state from the source's own Durable Object, which is fresher than its last report to D1.
      source.interval_ms ? c.env.SOURCE.getByName(source.id).status() : null,
      // For a source Subscriptions connects to: whether it is connected right now.
      source.type === "websocket" ? c.env.SOURCE.getByName(source.id).connection() : null,
    ]);
    return c.json({ source: { ...source, config: JSON.parse(source.config) }, subscriptions: subscriptions.results, poller, connection });
  });

  app.post("/v1/sources/:id/poll", async (c) => {
    const source = await c.env.DB.prepare("SELECT id, interval_ms FROM sources WHERE id = ?").bind(c.req.param("id")).first<SourceRow>();
    if (!source) throw new UserError(`No source "${c.req.param("id")}"`, 404);
    if (!source.interval_ms) throw new UserError("Only polled sources with an active subscription can be polled");
    return c.json(await c.env.SOURCE.getByName(source.id).pollNow());
  });

  // -- streams ------------------------------------------------------------------------------

  // A stream is what `Source.custom({ name })` reads: a named, retained log that anything holding
  // a token can write to. It exists from the first time either side names it.

  app.get("/v1/streams", async (c) => {
    const rows = await c.env.DB.prepare(
      `SELECT s.id, json_extract(s.config, '$.name') AS name, s.status, s.last_observed_at, s.created_at,
              (SELECT COUNT(*) FROM subscription_sources ss JOIN subscriptions sub ON sub.id = ss.subscription_id AND sub.status = 'active' WHERE ss.source_id = s.id) AS subscriptions,
              (SELECT COUNT(*) FROM observations o WHERE o.source_id = s.id) AS observations
       FROM sources s WHERE s.type = 'custom' ORDER BY s.created_at`,
    ).all();
    return c.json({ streams: rows.results });
  });

  app.get("/v1/streams/:name", async (c) => {
    const name = c.req.param("name");
    if (c.req.header("upgrade")?.toLowerCase() === "websocket") {
      // To publish. The stream's Durable Object holds the socket, so an idle publisher hibernates.
      const stream = await ensureStream(c.env, name);
      const url = new URL(c.req.url);
      url.searchParams.set("stream", stream.id);
      return c.env.SOURCE.getByName(stream.id).fetch(new Request(url, c.req.raw));
    }
    const id = await sourceId({ type: "custom", config: { name } });
    const source = await c.env.DB.prepare("SELECT * FROM sources WHERE id = ?").bind(id).first<SourceRow>();
    if (!source) throw new UserError(`No stream "${name}"`, 404);
    const [subscriptions, publishers] = await Promise.all([
      c.env.DB.prepare("SELECT sub.id, sub.name, sub.status FROM subscription_sources ss JOIN subscriptions sub ON sub.id = ss.subscription_id WHERE ss.source_id = ?").bind(id).all(),
      c.env.SOURCE.getByName(id).publishers(),
    ]);
    return c.json({ id, name, status: source.status, lastObservedAt: source.last_observed_at, createdAt: source.created_at, publishers, subscriptions: subscriptions.results });
  });

  const publishOnce = async (c: { env: SubscriptionsEnv; req: { param(name: "name"): string; json<T>(): Promise<T> } }) =>
    receivePush(c.env, c.req.param("name"), await c.req.json<PushedObservation>());
  app.post("/v1/streams/:name", publishOnce);
  app.post("/v1/push/:name", publishOnce);

  app.get("/v1/observations", async (c) => {
    const source = c.req.query("source");
    const rows = await c.env.DB.prepare(`SELECT * FROM observations ${source ? "WHERE source_id = ?" : ""} ORDER BY observed_at DESC LIMIT ?`)
      .bind(...[...(source ? [source] : []), limitOf(c.req.query("limit"))])
      .all<ObservationRow>();
    return c.json({ observations: rows.results.map(envelope) });
  });

  app.get("/v1/observations/:id", async (c) => {
    const row = await getObservation(c.env.DB, c.req.param("id"));
    if (!row) throw new UserError(`No observation "${c.req.param("id")}"`, 404);
    const runs = await c.env.DB.prepare(
      "SELECT r.id, r.subscription_id, s.name AS subscription, r.status, r.reason, r.replay_id, r.started_at FROM runs r LEFT JOIN subscriptions s ON s.id = r.subscription_id WHERE r.observation_id = ? ORDER BY r.started_at",
    )
      .bind(row.id)
      .all();
    const observation = await hydrate(c.env, row).catch(() => undefined);
    return c.json({ observation: envelope(row), text: observation?.text.slice(0, 50_000), runs: runs.results });
  });

  app.get("/v1/observations/:id/content", async (c) => {
    const row = await getObservation(c.env.DB, c.req.param("id"));
    const object = row && (await c.env.BLOBS.get(row.r2_key));
    if (!row || !object) throw new UserError(`No content retained for "${c.req.param("id")}"`, 404);
    // Served as plain text whatever it is: this is content fetched from elsewhere.
    return new Response(object.body, { headers: { "content-type": "text/plain; charset=utf-8", "x-content-type-options": "nosniff" } });
  });

  // -- replay and evaluation ----------------------------------------------------------------

  app.put("/v1/subscriptions/:id/labels/:observation", async (c) => {
    const subscription = await subscriptionOr404(c.env.DB, c.req.param("id"));
    const body = await c.req.json<{ relevant?: boolean; expected?: unknown }>();
    if (typeof body.relevant !== "boolean") throw new UserError("Invalid label: relevant must be true or false");
    await c.env.DB.prepare(
      `INSERT INTO labels (subscription_id, observation_id, relevant, expected, created_at) VALUES (?, ?, ?, ?, ?)
       ON CONFLICT (subscription_id, observation_id) DO UPDATE SET relevant = excluded.relevant, expected = excluded.expected`,
    )
      .bind(subscription.id, c.req.param("observation"), body.relevant ? 1 : 0, body.expected === undefined ? null : JSON.stringify(body.expected), nowIso())
      .run();
    return c.json({ subscriptionId: subscription.id, observationId: c.req.param("observation"), relevant: body.relevant });
  });

  app.post("/v1/subscriptions/:id/replay", async (c) => {
    const body = await c.req.json<{ from?: string; to?: string; version?: number; dryRun?: boolean }>().catch(() => ({}));
    const replay = await startReplay(c.var.runtime, c.executionCtx, c.req.param("id"), body);
    return c.json({ id: replay.id, status: replay.status }, 202);
  });

  app.get("/v1/replays/:id", async (c) => {
    const replay = await getReplay(c.env.DB, c.req.param("id"));
    if (!replay) throw new UserError(`No replay "${c.req.param("id")}"`, 404);
    return c.json({ ...replay, summary: replay.summary ? JSON.parse(replay.summary) : null });
  });

  app.get("/v1/subscriptions/:id/replays", async (c) => {
    const subscription = await subscriptionOr404(c.env.DB, c.req.param("id"));
    const rows = await c.env.DB.prepare("SELECT * FROM replays WHERE subscription_id = ? ORDER BY created_at DESC LIMIT 20").bind(subscription.id).all<{ summary: string | null }>();
    return c.json({ replays: rows.results.map((r) => ({ ...r, summary: r.summary ? JSON.parse(r.summary) : null })) });
  });

  // -- health -------------------------------------------------------------------------------

  app.get("/v1/health", async (c) => {
    const [sources, deliveries, runs] = await Promise.all([
      c.env.DB.prepare("SELECT status, COUNT(*) AS n FROM sources GROUP BY status").all<{ status: string; n: number }>(),
      c.env.DB.prepare("SELECT status, COUNT(*) AS n FROM deliveries GROUP BY status").all<{ status: string; n: number }>(),
      c.env.DB.prepare("SELECT status, COUNT(*) AS n FROM runs WHERE replay_id IS NULL AND started_at > ? GROUP BY status").bind(new Date(Date.now() - 86_400_000).toISOString()).all<{ status: string; n: number }>(),
    ]);
    const tally = (rows: Array<{ status: string; n: number }>) => Object.fromEntries(rows.map((r) => [r.status, r.n]));
    return c.json({ sources: tally(sources.results), deliveries: tally(deliveries.results), runsLast24h: tally(runs.results) });
  });

  return app;
}

/** Records a replay and sets it going: as a Workflow where one is bound, otherwise in the background of this request. */
export async function startReplay(runtime: Runtime, ctx: { waitUntil(promise: Promise<unknown>): void }, subscription: string, request: ReplayRequest): Promise<ReplayRow> {
  const replay = await createReplay(runtime, subscription, request);
  if (runtime.env.REPLAY) {
    // Durable, a page per step: a long replay survives the Worker being restarted.
    await runtime.env.REPLAY.create({ id: replay.id, params: { replayId: replay.id } });
  } else {
    ctx.waitUntil(runReplay(runtime, replay.id).catch(() => undefined));
  }
  return replay;
}

export interface FunnelStep {
  readonly index: number;
  readonly kind: string;
  readonly label: string;
  readonly entered: number;
  readonly passed: number;
  readonly avgMs: number;
  readonly tokens: number;
}

/** How many runs reached each step, and how many got past it, over the active version's recent runs. */
export async function stepFunnel(db: D1Database, subscriptionId: string, versionId: string | null): Promise<Array<FunnelStep>> {
  if (!versionId) return [];
  const rows = await db
    .prepare(
      `SELECT CAST(json_extract(s.value, '$.index') AS INTEGER) AS idx,
              json_extract(s.value, '$.kind') AS kind,
              json_extract(s.value, '$.label') AS label,
              COUNT(*) AS entered,
              SUM(json_extract(s.value, '$.outcome') = 'passed') AS passed,
              AVG(json_extract(s.value, '$.ms')) AS avg_ms,
              SUM(COALESCE(json_extract(s.value, '$.tokens'), 0)) AS tokens
       FROM (SELECT steps FROM runs WHERE subscription_id = ? AND subscription_version_id = ? AND replay_id IS NULL ORDER BY started_at DESC LIMIT 2000) r,
            json_each(r.steps) s
       GROUP BY idx, kind, label ORDER BY idx`,
    )
    .bind(subscriptionId, versionId)
    .all<{ idx: number; kind: string; label: string; entered: number; passed: number; avg_ms: number; tokens: number }>();
  return rows.results.map((r) => ({ index: r.idx, kind: r.kind, label: r.label, entered: r.entered, passed: r.passed, avgMs: Math.round(r.avg_ms), tokens: r.tokens }));
}

/** Re-enqueues work that was recorded but whose queue message was lost. Called by the scheduled handler. */
export async function reconcile(runtime: Runtime): Promise<{ deliveries: number; runs: number; staleSources: number }> {
  const { env } = runtime;
  const db = env.DB;
  const now = Date.now();
  const iso = (ms: number) => new Date(ms).toISOString();

  // Deliveries due more than a minute ago with nothing in flight for them.
  const due = await db
    .prepare("SELECT id FROM deliveries WHERE status IN ('pending', 'failed') AND next_attempt_at IS NOT NULL AND next_attempt_at < ? LIMIT 100")
    .bind(iso(now - 60_000))
    .all<{ id: string }>();
  if (due.results.length > 0) {
    await db.batch(due.results.map((d) => db.prepare("UPDATE deliveries SET next_attempt_at = ? WHERE id = ?").bind(iso(now + 10 * 60_000), d.id)));
    await env.DELIVERY_QUEUE.sendBatch(due.results.map((d) => ({ body: { t: "deliver", deliveryId: d.id } satisfies QueueMessage })));
  }

  // Runs claimed long ago and never finished: the invocation processing them died.
  const stuck = await db
    .prepare("SELECT DISTINCT observation_id FROM runs WHERE status = 'running' AND replay_id IS NULL AND started_at < ? AND attempts < 5 LIMIT 100")
    .bind(iso(now - 5 * 60_000))
    .all<{ observation_id: string }>();
  if (stuck.results.length > 0) {
    await env.PROCESS_QUEUE.sendBatch(stuck.results.map((r) => ({ body: { t: "observe", observationId: r.observation_id } satisfies QueueMessage })));
  }

  // A polled or connected source that has not reported within three intervals (or 15 min) has stopped. Say so, and restart it.
  const sources = await db.prepare("SELECT * FROM sources WHERE (interval_ms IS NOT NULL OR type = 'websocket') AND status IN ('active', 'failing')").all<SourceRow>();
  let staleSources = 0;
  for (const source of sources.results) {
    const allowed = Math.max(3 * (source.interval_ms ?? 0), 15 * 60_000);
    const last = Date.parse(source.last_checked_at ?? source.created_at);
    if (now - last <= allowed) continue;
    staleSources += 1;
    const note = source.type === "websocket" ? `No connection heartbeat since ${source.last_checked_at ?? "it was created"}` : `No successful check since ${source.last_checked_at ?? "it was created"}`;
    await db.prepare("UPDATE sources SET status = 'stale', last_error = ? WHERE id = ?").bind(note, source.id).run();
    if (source.type === "websocket") {
      await env.SOURCE.getByName(source.id)
        .listen({ sourceId: source.id, config: JSON.parse(source.config) as Record<string, unknown> })
        .catch(() => undefined);
    } else {
      await env.SOURCE.getByName(source.id).pollNow().catch(() => undefined);
    }
  }
  return { deliveries: due.results.length, runs: stuck.results.length, staleSources };
}

/** Deletes expired MCP webhook destinations and observations older than the longest requested retention. */
export async function expire(env: SubscriptionsEnv): Promise<number> {
  await env.DB.prepare("DELETE FROM destinations WHERE origin = 'mcp' AND expires_at IS NOT NULL AND expires_at <= ?").bind(nowIso()).run();
  const rows = await env.DB.prepare(
    `SELECT o.id, o.r2_key FROM observations o
     WHERE o.observed_at < strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-' || COALESCE(
       (SELECT MAX(s.retention_days) FROM subscription_sources ss JOIN subscriptions s ON s.id = ss.subscription_id WHERE ss.source_id = o.source_id), 30) || ' days')
     LIMIT 200`,
  ).all<{ id: string; r2_key: string }>();
  if (rows.results.length === 0) return 0;
  await env.BLOBS.delete(rows.results.map((r) => r.r2_key));
  await env.DB.batch(rows.results.map((r) => env.DB.prepare("DELETE FROM observations WHERE id = ?").bind(r.id)));
  return rows.results.length;
}
