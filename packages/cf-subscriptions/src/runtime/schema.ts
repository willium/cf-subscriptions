/**
 * D1 schema. Applied by the Worker itself (see `migrate`), so a project needs no migration step:
 * create the database, bind it as `DB`, deploy.
 *
 * D1 holds configuration, relationships and the event index. Raw content is in R2 and
 * high-frequency polling state is in each source's Durable Object.
 */
const MIGRATIONS: ReadonlyArray<{ readonly id: number; readonly statements: ReadonlyArray<string> }> = [
  {
    id: 1,
    statements: [
      `CREATE TABLE sources (
        id TEXT PRIMARY KEY,
        type TEXT NOT NULL,
        config TEXT NOT NULL,
        interval_ms INTEGER,
        status TEXT NOT NULL DEFAULT 'active',
        last_checked_at TEXT,
        last_observed_at TEXT,
        last_error TEXT,
        consecutive_failures INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL
      )`,
      `CREATE TABLE subscriptions (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL UNIQUE,
        kind TEXT NOT NULL,
        active_version_id TEXT,
        status TEXT NOT NULL DEFAULT 'active',
        retention_days INTEGER NOT NULL DEFAULT 30,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      )`,
      `CREATE TABLE subscription_versions (
        id TEXT PRIMARY KEY,
        subscription_id TEXT NOT NULL,
        version INTEGER NOT NULL,
        plan TEXT,
        handler_ref TEXT,
        template_input TEXT,
        sources TEXT NOT NULL,
        steps TEXT NOT NULL DEFAULT '[]',
        definition_hash TEXT NOT NULL,
        created_at TEXT NOT NULL,
        UNIQUE (subscription_id, version)
      )`,
      `CREATE TABLE subscription_sources (
        subscription_id TEXT NOT NULL,
        source_id TEXT NOT NULL,
        matches TEXT NOT NULL DEFAULT '[null]',
        cadence_ms INTEGER,
        backfill INTEGER NOT NULL DEFAULT 0,
        state TEXT,
        PRIMARY KEY (subscription_id, source_id)
      )`,
      `CREATE INDEX subscription_sources_by_source ON subscription_sources (source_id)`,
      `CREATE TABLE destinations (
        id TEXT PRIMARY KEY,
        subscription_id TEXT NOT NULL,
        type TEXT NOT NULL,
        config TEXT NOT NULL,
        origin TEXT NOT NULL DEFAULT 'api',
        status TEXT NOT NULL DEFAULT 'active',
        created_at TEXT NOT NULL
      )`,
      `CREATE INDEX destinations_by_subscription ON destinations (subscription_id)`,
      `CREATE TABLE observations (
        id TEXT PRIMARY KEY,
        source_id TEXT NOT NULL,
        item_key TEXT NOT NULL,
        observed_at TEXT NOT NULL,
        published_at TEXT,
        content_type TEXT NOT NULL,
        content_hash TEXT NOT NULL,
        r2_key TEXT NOT NULL,
        url TEXT,
        previous_id TEXT,
        size INTEGER NOT NULL DEFAULT 0,
        metadata TEXT NOT NULL DEFAULT '{}'
      )`,
      `CREATE INDEX observations_by_source ON observations (source_id, observed_at)`,
      `CREATE INDEX observations_by_time ON observations (observed_at)`,
      `CREATE TABLE runs (
        id TEXT PRIMARY KEY,
        observation_id TEXT NOT NULL,
        subscription_id TEXT NOT NULL,
        subscription_version_id TEXT NOT NULL,
        replay_id TEXT,
        status TEXT NOT NULL,
        reason TEXT,
        steps TEXT NOT NULL DEFAULT '[]',
        error TEXT,
        attempts INTEGER NOT NULL DEFAULT 0,
        tokens INTEGER NOT NULL DEFAULT 0,
        started_at TEXT NOT NULL,
        finished_at TEXT,
        duration_ms INTEGER
      )`,
      `CREATE INDEX runs_by_subscription ON runs (subscription_id, started_at)`,
      `CREATE INDEX runs_by_observation ON runs (observation_id)`,
      `CREATE INDEX runs_by_replay ON runs (replay_id)`,
      `CREATE INDEX runs_by_status ON runs (status, started_at)`,
      `CREATE TABLE events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        id TEXT NOT NULL UNIQUE,
        subscription_id TEXT NOT NULL,
        subscription_version_id TEXT NOT NULL,
        subscription_version INTEGER NOT NULL,
        run_id TEXT NOT NULL,
        replay_id TEXT,
        created_at TEXT NOT NULL,
        data TEXT NOT NULL,
        decision TEXT
      )`,
      `CREATE INDEX events_by_subscription ON events (subscription_id, seq)`,
      `CREATE INDEX events_by_run ON events (run_id)`,
      `CREATE TABLE event_observations (
        event_id TEXT NOT NULL,
        observation_id TEXT NOT NULL,
        relation TEXT NOT NULL DEFAULT 'origin',
        added_at TEXT NOT NULL,
        PRIMARY KEY (event_id, observation_id)
      )`,
      `CREATE TABLE run_links (
        run_id TEXT NOT NULL,
        observation_id TEXT NOT NULL,
        relation TEXT NOT NULL DEFAULT 'corroborates',
        added_at TEXT NOT NULL,
        PRIMARY KEY (run_id, observation_id)
      )`,
      `CREATE TABLE deliveries (
        id TEXT PRIMARY KEY,
        event_id TEXT NOT NULL,
        destination_id TEXT NOT NULL,
        subscription_id TEXT NOT NULL,
        status TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        next_attempt_at TEXT,
        last_error TEXT,
        last_status INTEGER,
        result TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        delivered_at TEXT
      )`,
      `CREATE INDEX deliveries_by_event ON deliveries (event_id)`,
      `CREATE INDEX deliveries_by_subscription ON deliveries (subscription_id, created_at)`,
      `CREATE INDEX deliveries_due ON deliveries (status, next_attempt_at)`,
      `CREATE TABLE dedupe (
        subscription_id TEXT NOT NULL,
        scope TEXT NOT NULL,
        key TEXT NOT NULL,
        run_id TEXT NOT NULL,
        created_at TEXT NOT NULL,
        PRIMARY KEY (subscription_id, scope, key)
      )`,
      `CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)`,
      `CREATE TABLE step_cache (
        key TEXT PRIMARY KEY,
        output TEXT NOT NULL,
        created_at TEXT NOT NULL
      )`,
      `CREATE TABLE labels (
        subscription_id TEXT NOT NULL,
        observation_id TEXT NOT NULL,
        relevant INTEGER NOT NULL,
        expected TEXT,
        created_at TEXT NOT NULL,
        PRIMARY KEY (subscription_id, observation_id)
      )`,
      `CREATE TABLE replays (
        id TEXT PRIMARY KEY,
        subscription_id TEXT NOT NULL,
        subscription_version_id TEXT NOT NULL,
        from_ts TEXT,
        to_ts TEXT,
        dry_run INTEGER NOT NULL DEFAULT 1,
        status TEXT NOT NULL,
        cursor TEXT,
        processed INTEGER NOT NULL DEFAULT 0,
        summary TEXT,
        created_at TEXT NOT NULL,
        finished_at TEXT
      )`,
    ],
  },
  {
    id: 2,
    statements: [
      `ALTER TABLE destinations ADD COLUMN expires_at TEXT`,
      `ALTER TABLE destinations ADD COLUMN secret_enc TEXT`,
      `CREATE INDEX destinations_expires ON destinations (expires_at) WHERE expires_at IS NOT NULL`,
    ],
  },
];

let migrated: WeakSet<D1Database> | undefined;

/** Brings the database up to date. Cheap after the first call in an isolate. */
export async function migrate(db: D1Database): Promise<void> {
  migrated ??= new WeakSet();
  if (migrated.has(db)) return;
  await db.exec("CREATE TABLE IF NOT EXISTS _subscriptions_migrations (id INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)");
  const applied = await db.prepare("SELECT id FROM _subscriptions_migrations").all<{ id: number }>();
  const done = new Set(applied.results.map((r) => r.id));
  for (const migration of MIGRATIONS) {
    if (done.has(migration.id)) continue;
    await db.batch([
      ...migration.statements.map((sql) => db.prepare(sql)),
      db
        .prepare("INSERT INTO _subscriptions_migrations (id, applied_at) VALUES (?, ?)")
        .bind(migration.id, new Date().toISOString()),
    ]);
  }
  migrated.add(db);
}
