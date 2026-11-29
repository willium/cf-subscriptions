import { Effect, Stream } from "effect";
import { EXTERNAL, POLLED, type DestinationSpec, type SourceDecl, type SourceType } from "../core/types";
import { canonical, errorMessage, nowIso, sha256, stableId, UserError } from "../core/util";
import { compilePlan, describeSteps, type Plan, validatePlan } from "../sdk/plan";
import { type RegisteredOperator, WatchRuntime } from "../sdk/runtime";
import type { WatchDefinition, WatchTemplate } from "../sdk/watch";
import { log, type WatchesEnv } from "./env";
import { migrate } from "./schema";
import { getVersion, getWatch, type ResolvedSource, type VersionRow, type WatchRow } from "./store";

/** Everything deployed with the Worker: the code that plans and API calls can refer to by name. */
export interface Registry {
  readonly watches: ReadonlyMap<string, WatchDefinition<any>>;
  readonly templates: ReadonlyMap<string, WatchTemplate<any, any>>;
  readonly operators: Readonly<Record<string, RegisteredOperator>>;
}

type Flow = Stream.Stream<unknown, unknown, WatchRuntime>;

/**
 * Runs a watch's stream with no observation to find out what it declares. Every source stream is
 * empty in this mode, so no step runs and no model is called.
 */
export async function discover(stream: Flow): Promise<{ decls: Array<SourceDecl>; retentionDays?: number }> {
  const decls: Array<SourceDecl> = [];
  let retentionDays: number | undefined;
  await Effect.runPromise(
    Stream.runDrain(stream).pipe(
      Effect.provideService(WatchRuntime, {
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
  if (decls.length === 0) throw new Error("A watch must start from at least one source");
  return { decls, retentionDays };
}

export async function sourceId(spec: SourceDecl["spec"]): Promise<string> {
  return stableId("src", spec.type, canonical(spec.config));
}

/** Two watches naming the same place, the same way, resolve to the same source and share one poller. */
export async function resolve(decls: ReadonlyArray<SourceDecl>): Promise<Array<ResolvedSource>> {
  return Promise.all(
    decls.map(async (decl) => {
      const id = await sourceId(decl.spec);
      return { ...decl, sourceId: id, key: await stableId("decl", id, canonical(decl.match ?? null)) };
    }),
  );
}

const compiled = new Map<string, Flow>();

/** The stream for a watch version. Built once per isolate and reused; a version never changes. */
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
  } else if (version.handler_ref?.startsWith("watch:")) {
    const definition = registry.watches.get(version.handler_ref.slice("watch:".length));
    if (!definition) throw new Error(`Watch "${version.handler_ref}" is not deployed with this Worker`);
    flow = definition.stream;
  } else {
    throw new Error(`Watch version ${version.id} has neither a plan nor a handler`);
  }
  if (compiled.size > 500) compiled.clear();
  compiled.set(version.id, flow);
  return flow;
}

export interface SaveInput {
  readonly name: string;
  readonly kind: WatchRow["kind"];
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
 * Creates a watch, or a new version of it if its definition changed. Then brings the source
 * subscriptions and pollers in line with the active version.
 */
export async function saveWatch(env: WatchesEnv, input: SaveInput): Promise<{ watch: WatchRow; version: VersionRow; created: boolean }> {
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

  let watch = await getWatch(db, input.name);
  if (watch && watch.kind !== input.kind) {
    throw new UserError(`A ${watch.kind}-defined watch named "${input.name}" already exists`, 409);
  }
  if (!watch) {
    const id = await stableId("wch", input.name);
    await db
      .prepare("INSERT INTO watches (id, name, kind, retention_days, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING")
      .bind(id, input.name, input.kind, input.retentionDays ?? 30, now, now)
      .run();
    watch = (await getWatch(db, id))!;
  }

  const active = watch.active_version_id ? await getVersion(db, watch.active_version_id) : null;
  let version = active;
  let created = false;
  if (!active || active.definition_hash !== definitionHash) {
    const latest = await db
      .prepare("SELECT COALESCE(MAX(version), 0) AS n FROM watch_versions WHERE watch_id = ?")
      .bind(watch.id)
      .first<{ n: number }>();
    const number = (latest?.n ?? 0) + 1;
    const id = await stableId("ver", watch.id, number);
    await db.batch([
      db
        .prepare(
          `INSERT INTO watch_versions (id, watch_id, version, plan, handler_ref, template_input, sources, steps, definition_hash, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .bind(
          id,
          watch.id,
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
        .prepare("UPDATE watches SET active_version_id = ?, retention_days = ?, updated_at = ? WHERE id = ?")
        .bind(id, input.retentionDays ?? watch.retention_days, now, watch.id),
    ]);
    version = (await getVersion(db, id))!;
    watch = (await getWatch(db, watch.id))!;
    created = true;
  }

  await subscribe(env, watch, sources);
  if (input.destinations) await reconcileDestinations(env, watch.id, input.destinations);
  return { watch, version: version!, created };
}

/** Makes `watch_sources` match the active version's sources, then updates every poller that is affected. */
async function subscribe(env: WatchesEnv, watch: WatchRow, sources: ReadonlyArray<ResolvedSource>): Promise<void> {
  const db = env.DB;
  const now = nowIso();
  const bySource = new Map<string, { spec: SourceDecl["spec"]; cadence?: number; backfill: number }>();
  for (const s of sources) {
    const entry = bySource.get(s.sourceId) ?? { spec: s.spec, cadence: undefined, backfill: 0 };
    if (s.everyMs !== undefined) entry.cadence = Math.min(entry.cadence ?? Infinity, s.everyMs);
    entry.backfill = Math.max(entry.backfill, s.backfill ?? 0);
    bySource.set(s.sourceId, entry);
  }

  const before = await db.prepare("SELECT source_id FROM watch_sources WHERE watch_id = ?").bind(watch.id).all<{ source_id: string }>();
  const removed = before.results.map((r) => r.source_id).filter((id) => !bySource.has(id));

  const statements: Array<D1PreparedStatement> = [];
  for (const [id, entry] of bySource) {
    statements.push(
      db
        .prepare("INSERT INTO sources (id, type, config, status, created_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING")
        .bind(id, entry.spec.type, JSON.stringify(entry.spec.config), EXTERNAL.has(entry.spec.type) ? "external" : "active", now),
      db
        .prepare(
          `INSERT INTO watch_sources (watch_id, source_id, cadence_ms, backfill) VALUES (?, ?, ?, ?)
           ON CONFLICT (watch_id, source_id) DO UPDATE SET cadence_ms = excluded.cadence_ms, backfill = excluded.backfill`,
        )
        .bind(watch.id, id, entry.cadence ?? null, entry.backfill),
    );
  }
  for (const id of removed) {
    statements.push(db.prepare("DELETE FROM watch_sources WHERE watch_id = ? AND source_id = ?").bind(watch.id, id));
  }
  if (statements.length > 0) await db.batch(statements);
  await Promise.all([...bySource.keys(), ...removed].map((id) => reconcileSource(env, id)));
}

/**
 * Sets a source's poller to the fastest cadence any active watch wants, or stops it when no
 * watch wants it. Pushed sources have no poller; they only need their row.
 */
export async function reconcileSource(env: WatchesEnv, id: string): Promise<void> {
  const db = env.DB;
  const source = await db.prepare("SELECT type, config FROM sources WHERE id = ?").bind(id).first<{ type: SourceType; config: string }>();
  if (!source) return;
  const demand = await db
    .prepare(
      `SELECT COUNT(*) AS watches, MIN(ws.cadence_ms) AS cadence, MAX(ws.backfill) AS backfill
       FROM watch_sources ws JOIN watches w ON w.id = ws.watch_id AND w.status = 'active'
       WHERE ws.source_id = ?`,
    )
    .bind(id)
    .first<{ watches: number; cadence: number | null; backfill: number | null }>();
  const wanted = (demand?.watches ?? 0) > 0;

  if (!POLLED.has(source.type)) {
    const status = !wanted ? "idle" : EXTERNAL.has(source.type) ? "external" : "active";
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

async function reconcileDestinations(env: WatchesEnv, watchId: string, specs: ReadonlyArray<DestinationSpec>): Promise<void> {
  const db = env.DB;
  const now = nowIso();
  const wanted = await Promise.all(
    specs.map(async (spec) => ({ spec, id: await stableId("dst", watchId, "code", spec.type, canonical(spec.config)) })),
  );
  const existing = await db.prepare("SELECT id FROM destinations WHERE watch_id = ? AND origin = 'code'").bind(watchId).all<{ id: string }>();
  const keep = new Set(wanted.map((w) => w.id));
  const statements = [
    ...wanted.map(({ spec, id }) =>
      db
        .prepare("INSERT INTO destinations (id, watch_id, type, config, origin, created_at) VALUES (?, ?, ?, ?, 'code', ?) ON CONFLICT (id) DO NOTHING")
        .bind(id, watchId, spec.type, JSON.stringify(spec.config), now),
    ),
    ...existing.results.filter((r) => !keep.has(r.id)).map((r) => db.prepare("DELETE FROM destinations WHERE id = ?").bind(r.id)),
  ];
  if (statements.length > 0) await db.batch(statements);
}

/** Saves a plan-defined watch from untrusted input. */
export async function savePlan(env: WatchesEnv, name: string, input: unknown): Promise<{ watch: WatchRow; version: VersionRow; created: boolean }> {
  const plan = validatePlan(input);
  return saveWatch(env, { name, kind: "plan", plan, decls: plan.sources, retentionDays: plan.retentionDays });
}

/** Creates, or reconfigures, an instance of a deployed template. */
export async function instantiate(
  env: WatchesEnv,
  registry: Registry,
  templateName: string,
  input: unknown,
  name?: string,
): Promise<{ watch: WatchRow; version: VersionRow; created: boolean }> {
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
  return saveWatch(env, {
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
 * Brings D1 in line with the watches defined in code. Run after each deploy (`POST /v1/sync`),
 * and by the scheduled handler whenever the deployed definitions differ from what was last synced.
 */
export async function sync(env: WatchesEnv, registry: Registry): Promise<{ watches: Array<{ name: string; version: number; created: boolean }> }> {
  await migrate(env.DB);
  const results: Array<{ name: string; version: number; created: boolean }> = [];
  for (const definition of registry.watches.values()) {
    const { decls, retentionDays } = await discover(definition.stream);
    const destinations = [
      ...(definition.destinations ?? []),
      ...(definition.onEvent ? [{ type: "handler" as const, config: { watch: definition.name } }] : []),
    ];
    const saved = await saveWatch(env, {
      name: definition.name,
      kind: "code",
      handlerRef: `watch:${definition.name}`,
      decls,
      retentionDays,
      destinations,
      salt: env.CF_VERSION_METADATA?.id,
    });
    results.push({ name: definition.name, version: saved.version.version, created: saved.created });
  }

  // A code-defined watch that is no longer deployed cannot run; pause it and release its sources.
  const deployed = [...registry.watches.keys()];
  const orphans = await env.DB.prepare("SELECT id, name FROM watches WHERE kind = 'code' AND status = 'active'").all<{ id: string; name: string }>();
  for (const orphan of orphans.results.filter((o) => !deployed.includes(o.name))) {
    await setStatus(env, orphan.id, "paused");
    log("info", "paused a watch that is no longer deployed", { watch: orphan.name });
  }
  await env.DB.prepare("INSERT INTO meta (key, value) VALUES ('synced', ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value")
    .bind(await signature(env, registry))
    .run();
  return { watches: results };
}

/** Identifies what is deployed, so the scheduled handler can tell when a sync is due. */
export async function signature(env: WatchesEnv, registry: Registry): Promise<string> {
  return sha256(canonical({ deploy: env.CF_VERSION_METADATA?.id ?? null, watches: [...registry.watches.keys()].sort() }));
}

export async function syncIfStale(env: WatchesEnv, registry: Registry): Promise<boolean> {
  await migrate(env.DB);
  const stored = await env.DB.prepare("SELECT value FROM meta WHERE key = 'synced'").first<{ value: string }>();
  if (stored?.value === (await signature(env, registry))) return false;
  await sync(env, registry);
  return true;
}

export async function setStatus(env: WatchesEnv, watchId: string, status: WatchRow["status"]): Promise<void> {
  await env.DB.prepare("UPDATE watches SET status = ?, updated_at = ? WHERE id = ?").bind(status, nowIso(), watchId).run();
  const sources = await env.DB.prepare("SELECT source_id FROM watch_sources WHERE watch_id = ?").bind(watchId).all<{ source_id: string }>();
  await Promise.all(sources.results.map((s) => reconcileSource(env, s.source_id)));
}

/** Removes a watch and everything recorded for it. Observations belong to sources and are kept. */
export async function deleteWatch(env: WatchesEnv, watchId: string): Promise<void> {
  const db = env.DB;
  const sources = await db.prepare("SELECT source_id FROM watch_sources WHERE watch_id = ?").bind(watchId).all<{ source_id: string }>();
  await db.batch([
    db.prepare("DELETE FROM watch_sources WHERE watch_id = ?").bind(watchId),
    db.prepare("DELETE FROM destinations WHERE watch_id = ?").bind(watchId),
    db.prepare("DELETE FROM deliveries WHERE watch_id = ?").bind(watchId),
    db.prepare("DELETE FROM event_observations WHERE event_id IN (SELECT id FROM events WHERE watch_id = ?)").bind(watchId),
    db.prepare("DELETE FROM run_links WHERE run_id IN (SELECT id FROM runs WHERE watch_id = ?)").bind(watchId),
    db.prepare("DELETE FROM events WHERE watch_id = ?").bind(watchId),
    db.prepare("DELETE FROM runs WHERE watch_id = ?").bind(watchId),
    db.prepare("DELETE FROM dedupe WHERE watch_id = ?").bind(watchId),
    db.prepare("DELETE FROM labels WHERE watch_id = ?").bind(watchId),
    db.prepare("DELETE FROM replays WHERE watch_id = ?").bind(watchId),
    db.prepare("DELETE FROM watch_versions WHERE watch_id = ?").bind(watchId),
    db.prepare("DELETE FROM watches WHERE id = ?").bind(watchId),
  ]);
  await Promise.all(sources.results.map((s) => reconcileSource(env, s.source_id)));
}
