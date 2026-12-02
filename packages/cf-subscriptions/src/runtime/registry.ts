import { Effect, Stream } from "effect";
import { CONNECTED, POLLED, type DestinationSpec, type SourceDecl, type SourceType } from "../core/types";
import { canonical, errorMessage, nowIso, sha256, stableId, UserError } from "../core/util";
import { compilePlan, describeSteps, type Plan, validatePlan } from "../sdk/plan";
import { type RegisteredOperator, SubscriptionRuntime } from "../sdk/runtime";
import type { SubscriptionDefinition, SubscriptionTemplate } from "../sdk/subscription";
import { log, type SubscriptionsEnv } from "./env";
import { migrate } from "./schema";
import { getSubscription, getVersion, type ResolvedSource, type SubscriptionRow, type VersionRow } from "./store";

/** Everything deployed with the Worker: the code that plans and API calls can refer to by name. */
export interface Registry {
  readonly subscriptions: ReadonlyMap<string, SubscriptionDefinition<any>>;
  readonly templates: ReadonlyMap<string, SubscriptionTemplate<any, any>>;
  readonly operators: Readonly<Record<string, RegisteredOperator>>;
}

type Flow = Stream.Stream<unknown, unknown, SubscriptionRuntime>;

/**
 * Runs a subscription's stream with no observation to find out what it declares. Every source stream is
 * empty in this mode, so no step runs and no model is called.
 */
export async function discover(stream: Flow): Promise<{ decls: Array<SourceDecl>; retentionDays?: number }> {
  const decls: Array<SourceDecl> = [];
  let retentionDays: number | undefined;
  await Effect.runPromise(
    Stream.runDrain(stream).pipe(
      Effect.provideService(SubscriptionRuntime, {
        run: undefined,
        feed: (declared) => {
          decls.push(...declared);
          return [];
        },
        declare: (declaration) => {
          if (declaration.retentionDays) retentionDays = Math.max(retentionDays ?? 0, declaration.retentionDays);
        },
      }),
    ) as Effect.Effect<void, unknown, never>,
  );
  if (decls.length === 0) throw new Error("A subscription must start from at least one source");
  return { decls, retentionDays };
}

export async function sourceId(spec: SourceDecl["spec"]): Promise<string> {
  return stableId("src", spec.type, canonical(spec.config));
}

/** Two subscriptions naming the same place, the same way, resolve to the same source and share one poller. */
export async function resolve(decls: ReadonlyArray<SourceDecl>): Promise<Array<ResolvedSource>> {
  return Promise.all(
    decls.map(async (decl) => {
      const id = await sourceId(decl.spec);
      return { ...decl, sourceId: id, key: await stableId("decl", id, canonical(decl.match ?? null)) };
    }),
  );
}

const compiled = new Map<string, Flow>();

/** The stream for a subscription version. Built once per isolate and reused; a version never changes. */
export async function streamFor(registry: Registry, version: VersionRow): Promise<Flow> {
  const cached = compiled.get(version.id);
  if (cached) return cached;
  let flow: Flow;
  if (version.plan) {
    flow = compilePlan(JSON.parse(version.plan) as Plan);
  } else if (version.handler_ref?.startsWith("template:")) {
    const template = registry.templates.get(version.handler_ref.slice("template:".length));
    if (!template) throw new Error(`Template "${version.handler_ref}" is not deployed with this Worker`);
    const config = await Effect.runPromise(template.decode(JSON.parse(version.template_input ?? "null")));
    flow = template.build(config);
  } else if (version.handler_ref?.startsWith("subscription:")) {
    const definition = registry.subscriptions.get(version.handler_ref.slice("subscription:".length));
    if (!definition) throw new Error(`Subscription "${version.handler_ref}" is not deployed with this Worker`);
    flow = definition.stream;
  } else {
    throw new Error(`Subscription version ${version.id} has neither a plan nor a handler`);
  }
  if (compiled.size > 500) compiled.clear();
  compiled.set(version.id, flow);
  return flow;
}

export interface SaveInput {
  readonly name: string;
  readonly kind: SubscriptionRow["kind"];
  readonly plan?: Plan;
  readonly handlerRef?: string;
  readonly templateInput?: unknown;
  readonly decls: ReadonlyArray<SourceDecl>;
  readonly retentionDays?: number;
  /** Destinations declared in code. Reconciled on every save; API-created ones are left alone. */
  readonly destinations?: ReadonlyArray<DestinationSpec>;
  /** Anything else that should make this a new version, such as the deployment id. */
  readonly salt?: string;
}

/**
 * Creates a subscription, or a new version of it if its definition changed. Then brings the source
 * bindings and pollers in line with the active version.
 */
export async function saveSubscription(env: SubscriptionsEnv, input: SaveInput): Promise<{ subscription: SubscriptionRow; version: VersionRow; created: boolean }> {
  await migrate(env.DB);
  const db = env.DB;
  const now = nowIso();
  const sources = await resolve(input.decls);
  const steps = input.plan ? describeSteps(input.plan) : [];
  const definitionHash = await sha256(
    canonical({
      kind: input.kind,
      plan: input.plan ?? null,
      handler: input.handlerRef ?? null,
      templateInput: input.templateInput ?? null,
      sources,
      salt: input.salt ?? null,
    }),
  );

  let subscription = await getSubscription(db, input.name);
  if (subscription && subscription.kind !== input.kind) {
    throw new UserError(`A ${subscription.kind}-defined subscription named "${input.name}" already exists`, 409);
  }
  if (!subscription) {
    const id = await stableId("sub", input.name);
    await db
      .prepare("INSERT INTO subscriptions (id, name, kind, retention_days, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING")
      .bind(id, input.name, input.kind, input.retentionDays ?? 30, now, now)
      .run();
    subscription = (await getSubscription(db, id))!;
  }

  const active = subscription.active_version_id ? await getVersion(db, subscription.active_version_id) : null;
  let version = active;
  let created = false;
  if (!active || active.definition_hash !== definitionHash) {
    const latest = await db
      .prepare("SELECT COALESCE(MAX(version), 0) AS n FROM subscription_versions WHERE subscription_id = ?")
      .bind(subscription.id)
      .first<{ n: number }>();
    const number = (latest?.n ?? 0) + 1;
    const id = await stableId("ver", subscription.id, number);
    await db.batch([
      db
        .prepare(
          `INSERT INTO subscription_versions (id, subscription_id, version, plan, handler_ref, template_input, sources, steps, definition_hash, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .bind(
          id,
          subscription.id,
          number,
          input.plan ? JSON.stringify(input.plan) : null,
          input.handlerRef ?? null,
          input.templateInput === undefined ? null : JSON.stringify(input.templateInput),
          JSON.stringify(sources),
          JSON.stringify(steps),
          definitionHash,
          now,
        ),
      db
        .prepare("UPDATE subscriptions SET active_version_id = ?, retention_days = ?, updated_at = ? WHERE id = ?")
        .bind(id, input.retentionDays ?? subscription.retention_days, now, subscription.id),
    ]);
    version = (await getVersion(db, id))!;
    subscription = (await getSubscription(db, subscription.id))!;
    created = true;
  }

  await attachSources(env, subscription, sources);
  if (input.destinations) await reconcileDestinations(env, subscription.id, input.destinations);
  return { subscription, version: version!, created };
}

/** Makes `subscription_sources` match the active version's sources, then updates every poller that is affected. */
async function attachSources(env: SubscriptionsEnv, subscription: SubscriptionRow, sources: ReadonlyArray<ResolvedSource>): Promise<void> {
  const db = env.DB;
  const now = nowIso();
  const bySource = new Map<string, { spec: SourceDecl["spec"]; cadence?: number; backfill: number }>();
  for (const s of sources) {
    const entry = bySource.get(s.sourceId) ?? { spec: s.spec, cadence: undefined, backfill: 0 };
    if (s.everyMs !== undefined) entry.cadence = Math.min(entry.cadence ?? Infinity, s.everyMs);
    entry.backfill = Math.max(entry.backfill, s.backfill ?? 0);
    bySource.set(s.sourceId, entry);
  }

  const before = await db.prepare("SELECT source_id FROM subscription_sources WHERE subscription_id = ?").bind(subscription.id).all<{ source_id: string }>();
  const removed = before.results.map((r) => r.source_id).filter((id) => !bySource.has(id));

  const statements: Array<D1PreparedStatement> = [];
  for (const [id, entry] of bySource) {
    statements.push(
      db
        .prepare("INSERT INTO sources (id, type, config, status, created_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING")
        .bind(id, entry.spec.type, JSON.stringify(entry.spec.config), "active", now),
      db
        .prepare(
          `INSERT INTO subscription_sources (subscription_id, source_id, cadence_ms, backfill) VALUES (?, ?, ?, ?)
           ON CONFLICT (subscription_id, source_id) DO UPDATE SET cadence_ms = excluded.cadence_ms, backfill = excluded.backfill`,
        )
        .bind(subscription.id, id, entry.cadence ?? null, entry.backfill),
    );
  }
  for (const id of removed) {
    statements.push(db.prepare("DELETE FROM subscription_sources WHERE subscription_id = ? AND source_id = ?").bind(subscription.id, id));
  }
  if (statements.length > 0) await db.batch(statements);
  await Promise.all([...bySource.keys(), ...removed].map((id) => reconcileSource(env, id)));
}

/**
 * Sets a source's poller to the fastest cadence any active subscription wants, or stops it when no
 * subscription wants it. A source Subscriptions connects to is connected or hung up the same way.
 * Pushed sources have neither; they only need their row.
 */
export async function reconcileSource(env: SubscriptionsEnv, id: string): Promise<void> {
  const db = env.DB;
  const source = await db.prepare("SELECT type, config FROM sources WHERE id = ?").bind(id).first<{ type: SourceType; config: string }>();
  if (!source) return;
  const demand = await db
    .prepare(
      `SELECT COUNT(*) AS subscriptions, MIN(ss.cadence_ms) AS cadence, MAX(ss.backfill) AS backfill
       FROM subscription_sources ss JOIN subscriptions s ON s.id = ss.subscription_id AND s.status = 'active'
       WHERE ss.source_id = ?`,
    )
    .bind(id)
    .first<{ subscriptions: number; cadence: number | null; backfill: number | null }>();
  const wanted = (demand?.subscriptions ?? 0) > 0;

  if (CONNECTED.has(source.type)) {
    const listener = env.SOURCE.getByName(id);
    if (!wanted) {
      await listener.hangUp();
      await db.prepare("UPDATE sources SET status = 'idle', interval_ms = NULL WHERE id = ?").bind(id).run();
      return;
    }
    await db.prepare("UPDATE sources SET status = CASE WHEN status = 'idle' THEN 'active' ELSE status END WHERE id = ?").bind(id).run();
    await listener.listen({ sourceId: id, config: JSON.parse(source.config) as Record<string, unknown> });
    return;
  }

  if (!POLLED.has(source.type)) {
    const status = wanted ? "active" : "idle";
    await db.prepare("UPDATE sources SET status = ?, interval_ms = NULL WHERE id = ?").bind(status, id).run();
    return;
  }

  const poller = env.SOURCE.getByName(id);
  if (!wanted) {
    await poller.stop();
    await db.prepare("UPDATE sources SET status = 'idle', interval_ms = NULL WHERE id = ?").bind(id).run();
    return;
  }
  const intervalMs = demand?.cadence ?? 5 * 60_000;
  await db.prepare("UPDATE sources SET interval_ms = ?, status = CASE WHEN status = 'idle' THEN 'active' ELSE status END WHERE id = ?").bind(intervalMs, id).run();
  await poller.configure({
    sourceId: id,
    type: source.type,
    config: JSON.parse(source.config) as Record<string, unknown>,
    intervalMs,
    backfill: demand?.backfill ?? 0,
  });
}

async function reconcileDestinations(env: SubscriptionsEnv, subscriptionId: string, specs: ReadonlyArray<DestinationSpec>): Promise<void> {
  const db = env.DB;
  const now = nowIso();
  const wanted = await Promise.all(
    specs.map(async (spec) => ({ spec, id: await stableId("dst", subscriptionId, "code", spec.type, canonical(spec.config)) })),
  );
  const existing = await db.prepare("SELECT id FROM destinations WHERE subscription_id = ? AND origin = 'code'").bind(subscriptionId).all<{ id: string }>();
  const keep = new Set(wanted.map((w) => w.id));
  const statements = [
    ...wanted.map(({ spec, id }) =>
      db
        .prepare("INSERT INTO destinations (id, subscription_id, type, config, origin, created_at) VALUES (?, ?, ?, ?, 'code', ?) ON CONFLICT (id) DO NOTHING")
        .bind(id, subscriptionId, spec.type, JSON.stringify(spec.config), now),
    ),
    ...existing.results.filter((r) => !keep.has(r.id)).map((r) => db.prepare("DELETE FROM destinations WHERE id = ?").bind(r.id)),
  ];
  if (statements.length > 0) await db.batch(statements);
}

/** Saves a plan-defined subscription from untrusted input. */
export async function savePlan(env: SubscriptionsEnv, name: string, input: unknown): Promise<{ subscription: SubscriptionRow; version: VersionRow; created: boolean }> {
  const plan = validatePlan(input);
  return saveSubscription(env, { name, kind: "plan", plan, decls: plan.sources, retentionDays: plan.retentionDays });
}

/** Creates, or reconfigures, an instance of a deployed template. */
export async function instantiate(
  env: SubscriptionsEnv,
  registry: Registry,
  templateName: string,
  input: unknown,
  name?: string,
): Promise<{ subscription: SubscriptionRow; version: VersionRow; created: boolean }> {
  const template = registry.templates.get(templateName);
  if (!template) throw new UserError(`No template named "${templateName}" is deployed with this Worker`, 404);
  const config = await Effect.runPromise(template.decode(input)).catch((error) => {
    throw new UserError(`Invalid input for template "${templateName}": ${errorMessage(error)}`);
  });
  const { decls, retentionDays } = await discover(template.build(config));
  const instance = name ?? `${templateName}-${(await sha256(canonical(input))).slice(0, 10)}`;
  const destinations = [
    ...(template.destinations?.(config) ?? []),
    ...(template.onEvent ? [{ type: "handler" as const, config: { template: templateName } }] : []),
  ];
  return saveSubscription(env, {
    name: instance,
    kind: "template",
    handlerRef: `template:${templateName}`,
    templateInput: input,
    decls,
    retentionDays,
    destinations,
    salt: env.CF_VERSION_METADATA?.id,
  });
}

/**
 * Brings D1 in line with the subscriptions defined in code. Run after each deploy (`POST /v1/sync`),
 * and by the scheduled handler whenever the deployed definitions differ from what was last synced.
 */
export async function sync(env: SubscriptionsEnv, registry: Registry): Promise<{ subscriptions: Array<{ name: string; version: number; created: boolean }> }> {
  await migrate(env.DB);
  const results: Array<{ name: string; version: number; created: boolean }> = [];
  for (const definition of registry.subscriptions.values()) {
    const { decls, retentionDays } = await discover(definition.stream);
    const destinations = [
      ...(definition.destinations ?? []),
      ...(definition.onEvent ? [{ type: "handler" as const, config: { subscription: definition.name } }] : []),
    ];
    const saved = await saveSubscription(env, {
      name: definition.name,
      kind: "code",
      handlerRef: `subscription:${definition.name}`,
      decls,
      retentionDays,
      destinations,
      salt: env.CF_VERSION_METADATA?.id,
    });
    results.push({ name: definition.name, version: saved.version.version, created: saved.created });
  }

  // A code-defined subscription that is no longer deployed cannot run; pause it and release its sources.
  const deployed = [...registry.subscriptions.keys()];
  const orphans = await env.DB.prepare("SELECT id, name FROM subscriptions WHERE kind = 'code' AND status = 'active'").all<{ id: string; name: string }>();
  for (const orphan of orphans.results.filter((o) => !deployed.includes(o.name))) {
    await setStatus(env, orphan.id, "paused");
    log("info", "paused a subscription that is no longer deployed", { subscription: orphan.name });
  }
  await env.DB.prepare("INSERT INTO meta (key, value) VALUES ('synced', ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value")
    .bind(await signature(env, registry))
    .run();
  return { subscriptions: results };
}

/** Identifies what is deployed, so the scheduled handler can tell when a sync is due. */
export async function signature(env: SubscriptionsEnv, registry: Registry): Promise<string> {
  return sha256(canonical({ deploy: env.CF_VERSION_METADATA?.id ?? null, subscriptions: [...registry.subscriptions.keys()].sort() }));
}

export async function syncIfStale(env: SubscriptionsEnv, registry: Registry): Promise<boolean> {
  await migrate(env.DB);
  const stored = await env.DB.prepare("SELECT value FROM meta WHERE key = 'synced'").first<{ value: string }>();
  if (stored?.value === (await signature(env, registry))) return false;
  await sync(env, registry);
  return true;
}

export async function setStatus(env: SubscriptionsEnv, subscriptionId: string, status: SubscriptionRow["status"]): Promise<void> {
  await env.DB.prepare("UPDATE subscriptions SET status = ?, updated_at = ? WHERE id = ?").bind(status, nowIso(), subscriptionId).run();
  const sources = await env.DB.prepare("SELECT source_id FROM subscription_sources WHERE subscription_id = ?").bind(subscriptionId).all<{ source_id: string }>();
  await Promise.all(sources.results.map((s) => reconcileSource(env, s.source_id)));
}

/** Removes a subscription and everything recorded for it. Observations belong to sources and are kept. */
export async function deleteSubscription(env: SubscriptionsEnv, subscriptionId: string): Promise<void> {
  const db = env.DB;
  const sources = await db.prepare("SELECT source_id FROM subscription_sources WHERE subscription_id = ?").bind(subscriptionId).all<{ source_id: string }>();
  await db.batch([
    db.prepare("DELETE FROM subscription_sources WHERE subscription_id = ?").bind(subscriptionId),
    db.prepare("DELETE FROM destinations WHERE subscription_id = ?").bind(subscriptionId),
    db.prepare("DELETE FROM deliveries WHERE subscription_id = ?").bind(subscriptionId),
    db.prepare("DELETE FROM event_observations WHERE event_id IN (SELECT id FROM events WHERE subscription_id = ?)").bind(subscriptionId),
    db.prepare("DELETE FROM run_links WHERE run_id IN (SELECT id FROM runs WHERE subscription_id = ?)").bind(subscriptionId),
    db.prepare("DELETE FROM events WHERE subscription_id = ?").bind(subscriptionId),
    db.prepare("DELETE FROM runs WHERE subscription_id = ?").bind(subscriptionId),
    db.prepare("DELETE FROM dedupe WHERE subscription_id = ?").bind(subscriptionId),
    db.prepare("DELETE FROM labels WHERE subscription_id = ?").bind(subscriptionId),
    db.prepare("DELETE FROM replays WHERE subscription_id = ?").bind(subscriptionId),
    db.prepare("DELETE FROM subscription_versions WHERE subscription_id = ?").bind(subscriptionId),
    db.prepare("DELETE FROM subscriptions WHERE id = ?").bind(subscriptionId),
  ]);
  await Promise.all(sources.results.map((s) => reconcileSource(env, s.source_id)));
}
