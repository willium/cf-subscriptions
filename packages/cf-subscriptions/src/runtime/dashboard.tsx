/** @jsxImportSource hono/jsx */
import { Hono } from "hono";
import type { Child } from "hono/jsx";
import { errorMessage, nowIso, safeEqual, UserError } from "../core/util";
import { startReplay, stepFunnel, token } from "./api";
import { attemptDelivery } from "./deliver";
import type { SubscriptionsEnv } from "./env";
import { hydrate } from "./observations";
import { setStatus } from "./registry";
import type { Runtime } from "./runtime";
import { migrate } from "./schema";
import { type DeliveryRow, type DestinationRow, envelope, type EventRow, getObservation, getSubscription, type RunRow, type SourceRow, type VersionRow } from "./store";
import { eventObservationIds } from "./store";

type Context = { Bindings: SubscriptionsEnv; Variables: { runtime: Runtime } };

/**
 * The dashboard: server-rendered from the same Worker, reading the same tables as the API.
 * No client-side framework and no third-party requests. Everything a subscription did is here to be
 * looked at: which sources it reads, how far each observation got, and what was delivered where.
 */

const CSS = `
:root {
  --ground: #eef2f4; --sheet: #f9fbfc; --ink: #12233b; --quiet: #5a6b7d; --rule: #cfd8df;
  --signal: #d9540b; --passed: #1f8a70; --dropped: #8494a3; --invalid: #b07d00; --failed: #c2362b;
  --bar: #dbe4ea; --focus: #1d5fd1;
}
@media (prefers-color-scheme: dark) {
  :root {
    --ground: #0f1a28; --sheet: #15233a; --ink: #e4ebf2; --quiet: #94a5b6; --rule: #2a3b52;
    --signal: #ff8a3d; --passed: #45c2a0; --dropped: #6c7f93; --invalid: #e0b040; --failed: #f0695c;
    --bar: #22334a; --focus: #7fb0ff;
  }
}
* { box-sizing: border-box; }
html { background: var(--ground); color: var(--ink); font: 15px/1.5 ui-sans-serif, system-ui, -apple-system, "Segoe UI", sans-serif; font-variant-numeric: tabular-nums; }
body { margin: 0; }
a { color: inherit; text-decoration-color: var(--rule); text-underline-offset: 3px; }
a:hover { text-decoration-color: var(--signal); }
:focus-visible { outline: 2px solid var(--focus); outline-offset: 2px; border-radius: 2px; }
header.top { display: flex; gap: 2rem; align-items: baseline; padding: 1.1rem clamp(1rem, 4vw, 3rem); border-bottom: 1px solid var(--rule); }
header.top .mark { font: 600 1.25rem/1 Charter, "Iowan Old Style", "Palatino Linotype", Georgia, serif; text-decoration: none; letter-spacing: -0.01em; }
header.top .mark::before { content: ""; display: inline-block; width: 0.55em; height: 0.55em; border-radius: 50%; background: var(--signal); margin-right: 0.45em; }
header.top nav { display: flex; gap: 1.4rem; flex: 1; }
header.top nav a { text-decoration: none; color: var(--quiet); }
header.top nav a[aria-current] { color: var(--ink); box-shadow: 0 2px 0 var(--signal); }
main { padding: 2rem clamp(1rem, 4vw, 3rem) 5rem; max-width: 76rem; }
h1 { font: 600 2rem/1.15 Charter, "Iowan Old Style", "Palatino Linotype", Georgia, serif; letter-spacing: -0.015em; margin: 0 0 0.3rem; }
h2 { font: 600 1.2rem/1.3 Charter, "Iowan Old Style", "Palatino Linotype", Georgia, serif; margin: 2.6rem 0 0.7rem; }
p.lede { color: var(--quiet); margin: 0 0 1.5rem; max-width: 62ch; }
.crumbs { color: var(--quiet); margin-bottom: 0.4rem; font-size: 0.9rem; }
table { border-collapse: collapse; width: 100%; background: var(--sheet); border: 1px solid var(--rule); }
th, td { text-align: left; padding: 0.5rem 0.8rem; border-bottom: 1px solid var(--rule); vertical-align: top; }
th { font-weight: 500; color: var(--quiet); font-size: 0.85rem; white-space: nowrap; }
tr:last-child td { border-bottom: 0; }
td.num, th.num { text-align: right; }
.scroll { overflow-x: auto; }
code, .id { font: 0.85em/1.4 ui-monospace, "SF Mono", Menlo, Consolas, monospace; }
.id { color: var(--quiet); }
pre { background: var(--sheet); border: 1px solid var(--rule); padding: 0.8rem 1rem; overflow: auto; max-height: 26rem; margin: 0.4rem 0 0; font: 0.82rem/1.5 ui-monospace, "SF Mono", Menlo, Consolas, monospace; white-space: pre-wrap; word-break: break-word; }
.state { display: inline-flex; align-items: center; gap: 0.4em; white-space: nowrap; }
.state::before { content: ""; width: 0.6em; height: 0.6em; border-radius: 50%; background: var(--dropped); }
.state.good::before { background: var(--passed); }
.state.warn::before { background: var(--invalid); }
.state.bad::before { background: var(--failed); }
.state.live::before { background: var(--signal); }
.quiet { color: var(--quiet); }
.empty { background: var(--sheet); border: 1px dashed var(--rule); padding: 1.2rem 1.4rem; color: var(--quiet); max-width: 62ch; }
.facts { display: flex; flex-wrap: wrap; gap: 0.4rem 2.4rem; margin: 0.8rem 0 0; padding: 0; list-style: none; }
.facts li span { color: var(--quiet); margin-right: 0.5em; }
form.inline { display: inline; }
button, input[type=submit] { font: inherit; color: var(--ink); background: var(--sheet); border: 1px solid var(--ink); padding: 0.3rem 0.8rem; cursor: pointer; border-radius: 3px; }
button:hover { background: var(--ink); color: var(--sheet); }
button.plain { border-color: var(--rule); }
.actions a[aria-current] { font-weight: 600; text-decoration-color: var(--signal); }
select, input[type=text], input[type=password], input[type=date], input[type=number] { font: inherit; color: var(--ink); background: var(--sheet); border: 1px solid var(--rule); padding: 0.3rem 0.5rem; border-radius: 3px; }
label { color: var(--quiet); margin-right: 0.9rem; }
.actions { display: flex; flex-wrap: wrap; gap: 0.6rem; align-items: center; margin-top: 1rem; }

/* The pipeline: each row is a step. The pale bar is how many observations reached it, drawn to
   the same scale down the page, and the solid part is how many got past. */
.flow { background: var(--sheet); border: 1px solid var(--rule); padding: 0.4rem 0; }
.flow .ends { padding: 0.7rem 1.1rem; color: var(--quiet); }
.flow .ends strong { color: var(--ink); font-weight: 500; }
.flow ol { list-style: none; margin: 0; padding: 0; border-block: 1px solid var(--rule); }
.flow li { display: grid; grid-template-columns: 11rem minmax(6rem, 1fr) 15rem; gap: 1.1rem; align-items: center; padding: 0.55rem 1.1rem; }
.flow li + li { border-top: 1px solid var(--rule); }
.flow .name { font-weight: 500; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.flow .name small { display: block; font-weight: 400; color: var(--quiet); font-size: 0.82rem; }
.flow .reach { height: 1.15rem; background: var(--bar); min-width: 3px; }
.flow .reach i { display: block; height: 100%; background: var(--passed); min-width: 2px; }
.flow li.last .reach i { background: var(--signal); }
.flow .tally { color: var(--quiet); font-size: 0.9rem; text-align: right; }
.flow .tally b { color: var(--ink); font-weight: 500; }
.trace { list-style: none; margin: 0; padding: 0; background: var(--sheet); border: 1px solid var(--rule); }
.trace > li { padding: 0.7rem 1.1rem; }
.trace > li + li { border-top: 1px solid var(--rule); }
.trace .head { display: flex; gap: 1rem; align-items: baseline; flex-wrap: wrap; }
.trace .head b { font-weight: 500; min-width: 10rem; }
.trace details { margin-top: 0.4rem; }
.trace summary { cursor: pointer; color: var(--quiet); }
@media (max-width: 44rem) {
  .flow li { grid-template-columns: 1fr; gap: 0.3rem; }
  .flow .tally { text-align: left; }
  header.top { flex-wrap: wrap; gap: 0.8rem 1.4rem; }
}
`;

function ago(iso: string | null | undefined): string {
  if (!iso) return "never";
  const seconds = Math.round((Date.now() - Date.parse(iso)) / 1000);
  if (seconds < 0) return `in ${every(-seconds * 1000)}`;
  if (seconds < 5) return "just now";
  if (seconds < 90) return `${seconds} s ago`;
  if (seconds < 5400) return `${Math.round(seconds / 60)} min ago`;
  if (seconds < 129_600) return `${Math.round(seconds / 3600)} h ago`;
  return `${Math.round(seconds / 86_400)} d ago`;
}

function every(ms: number | null | undefined): string {
  if (!ms) return "pushed";
  if (ms < 60_000) return `${Math.round(ms / 1000)} s`;
  if (ms < 3_600_000) return `${Math.round(ms / 60_000)} min`;
  return `${Math.round(ms / 3_600_000)} h`;
}

const When = ({ at }: { at: string | null | undefined }) => <time title={at ?? ""}>{ago(at)}</time>;

const TONE: Record<string, string> = {
  emitted: "live", delivered: "good", active: "good", complete: "good", passed: "good",
  filtered: "", dropped: "", idle: "", paused: "", queued: "", pending: "",
  invalid: "warn", failing: "warn", stale: "warn", running: "warn",
  failed: "bad", dead: "bad",
};
const State = ({ of }: { of: string }) => <span class={`state ${TONE[of] ?? ""}`}>{of}</span>;

const WORDS: Record<string, string> = {
  idle: "no subscription reads it",
  stale: "it has stopped reporting",
};

const HEADINGS: Record<string, string> = {
  emitted: "This run emitted an event",
  filtered: "This run had nothing to emit",
  invalid: "A model's answer could not be used",
  failed: "This run failed",
  running: "This run is in progress",
};

function describeSource(type: string, config: Record<string, unknown>): string {
  if (type === "search") return `“${String(config.query)}”${config.provider ? ` on ${String(config.provider)}` : ""}`;
  if (type === "browser" && !config.url) return "browser script";
  return String(config.url ?? config.inbox ?? config.name ?? type);
}

function Page(props: { title: string; at: string; children?: Child }) {
  const tabs = [["/", "Subscriptions"], ["/sources", "Sources"], ["/deliveries", "Deliveries"]] as const;
  return (
    <html lang="en">
      <head>
        <meta charset="utf-8" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <meta name="robots" content="noindex" />
        <title>{`Subscriptions: ${props.title}`}</title>
        <style dangerouslySetInnerHTML={{ __html: CSS }} />
      </head>
      <body>
        <header class="top">
          <a class="mark" href="/">Subscriptions</a>
          <nav>
            {tabs.map(([href, label]) => (
              <a href={href} aria-current={props.at === href ? "page" : undefined}>{label}</a>
            ))}
          </nav>
          <form method="post" action="/logout" class="inline"><button class="plain">Sign out</button></form>
        </header>
        <main>{props.children}</main>
      </body>
    </html>
  );
}

const Json = ({ value }: { value: unknown }) => <pre>{typeof value === "string" ? value : JSON.stringify(value, null, 2)}</pre>;

export function dashboard(makeRuntime: (env: SubscriptionsEnv) => Runtime): Hono<Context> {
  const app = new Hono<Context>();

  app.onError((error, c) => {
    const status = error instanceof UserError ? error.status : 500;
    return c.html(<Page title="Problem" at=""><h1>{status === 404 ? "Not found" : "That did not work"}</h1><p class="lede">{errorMessage(error)}</p><p><a href="/">Back to subscriptions</a></p></Page>, status);
  });

  app.get("/login", (c) =>
    c.html(
      <html lang="en">
        <head><meta charset="utf-8" /><meta name="viewport" content="width=device-width, initial-scale=1" /><title>Subscriptions: sign in</title><style dangerouslySetInnerHTML={{ __html: CSS }} /></head>
        <body>
          <main>
            <h1>Subscriptions</h1>
            <p class="lede">{c.env.SUBSCRIPTIONS_API_TOKEN ? "Sign in with this deployment's API token." : "This deployment has no API token yet. Set the SUBSCRIPTIONS_API_TOKEN secret, then use it to sign in."}</p>
            {c.req.query("failed") ? <p class="state bad">That API token wasn’t accepted.</p> : null}
            <form method="post" action="/login" class="actions">
              <label for="token">API token</label>
              <input id="token" type="password" name="token" autocomplete="current-password" required autofocus />
              <button>Sign in</button>
            </form>
          </main>
        </body>
      </html>,
    ),
  );

  app.post("/login", async (c) => {
    const form = await c.req.parseBody();
    const expected = c.env.SUBSCRIPTIONS_API_TOKEN;
    if (!expected || !(await safeEqual(String(form.token ?? ""), expected))) return c.redirect("/login?failed=1", 303);
    c.header("set-cookie", `subscriptions_token=${encodeURIComponent(expected)}; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=2592000`);
    return c.redirect("/", 303);
  });

  app.post("/logout", (c) => {
    c.header("set-cookie", "subscriptions_token=; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=0");
    return c.redirect("/login", 303);
  });

  app.use("*", async (c, next) => {
    const expected = c.env.SUBSCRIPTIONS_API_TOKEN;
    if (!expected || !(await safeEqual(token(c.req.raw), expected))) return c.redirect("/login", 303);
    // The cookie is SameSite=Strict; this also refuses a cross-site form post outright.
    if (c.req.method !== "GET") {
      const origin = c.req.header("origin");
      if (origin && new URL(origin).host !== new URL(c.req.url).host) return c.text("Cross-site request refused", 403);
    }
    await migrate(c.env.DB);
    c.set("runtime", makeRuntime(c.env));
    await next();
  });

  const subscriptionOr404 = async (db: D1Database, id: string) => {
    const subscription = await getSubscription(db, id);
    if (!subscription) throw new UserError(`There is no subscription called "${id}".`, 404);
    return subscription;
  };

  // -- subscriptions ------------------------------------------------------------------------

  app.get("/", async (c) => {
    const db = c.env.DB;
    const day = new Date(Date.now() - 86_400_000).toISOString();
    const [subscriptions, trouble] = await Promise.all([
      db.prepare(
        `SELECT s.id, s.name, s.kind, s.status, v.version,
           (SELECT COUNT(*) FROM subscription_sources ss WHERE ss.subscription_id = s.id) AS sources,
           (SELECT COUNT(*) FROM runs r WHERE r.subscription_id = s.id AND r.replay_id IS NULL AND r.started_at > ?1) AS runs,
           (SELECT COUNT(*) FROM events e WHERE e.subscription_id = s.id AND e.replay_id IS NULL AND e.created_at > ?1) AS events,
           (SELECT MAX(created_at) FROM events e WHERE e.subscription_id = s.id AND e.replay_id IS NULL) AS last_event_at,
           (SELECT COUNT(*) FROM runs r WHERE r.subscription_id = s.id AND r.replay_id IS NULL AND r.status IN ('failed', 'invalid') AND r.started_at > ?1) AS problems
         FROM subscriptions s LEFT JOIN subscription_versions v ON v.id = s.active_version_id ORDER BY s.name`,
      ).bind(day).all<Record<string, any>>(),
      db.prepare(
        `SELECT (SELECT COUNT(*) FROM sources WHERE status IN ('failing', 'stale')) AS sources,
                (SELECT COUNT(*) FROM deliveries WHERE status = 'dead') AS dead,
                (SELECT COUNT(*) FROM deliveries WHERE status = 'failed') AS retrying`,
      ).first<{ sources: number; dead: number; retrying: number }>(),
    ]);
    return c.html(
      <Page title="Subscriptions" at="/">
        <h1>Subscriptions</h1>
        <p class="lede">Each subscription reads from sources and applies rules to decide what to emit. Events can go to one or more destinations. Counts cover the last 24 hours.</p>
        {trouble && (trouble.sources || trouble.dead || trouble.retrying) ? (
          <ul class="facts">
            {trouble.sources ? <li><a href="/sources"><span class="state warn">{trouble.sources} sources need attention</span></a></li> : null}
            {trouble.dead ? <li><a href="/deliveries?status=dead"><span class="state bad">{trouble.dead} deliveries gave up</span></a></li> : null}
            {trouble.retrying ? <li><a href="/deliveries?status=failed"><span class="state warn">{trouble.retrying} deliveries are retrying</span></a></li> : null}
          </ul>
        ) : null}
        <h2>All subscriptions</h2>
        {subscriptions.results.length === 0 ? (
          <p class="empty">No subscriptions yet. Define one in code and deploy, or create one with <code>POST /v1/subscriptions</code>.</p>
        ) : (
          <div class="scroll">
            <table>
              <thead><tr><th>Subscription</th><th>Defined in</th><th class="num">Version</th><th class="num">Sources</th><th class="num">Observations</th><th class="num">Events</th><th>Last event</th><th>State</th></tr></thead>
              <tbody>
                {subscriptions.results.map((s) => (
                  <tr>
                    <td><a href={`/subscriptions/${s.name}`}>{s.name}</a></td>
                    <td>{s.kind === "plan" ? "a stored plan" : s.kind === "template" ? "a template" : "code"}</td>
                    <td class="num">{s.version ?? ""}</td>
                    <td class="num">{s.sources}</td>
                    <td class="num">{s.runs}</td>
                    <td class="num">{s.events}</td>
                    <td><When at={s.last_event_at} /></td>
                    <td><State of={s.status} />{s.problems ? <span class="state bad" style="margin-left:0.8em">{s.problems} problem runs</span> : null}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Page>,
    );
  });

  app.get("/subscriptions/:id", async (c) => {
    const db = c.env.DB;
    const subscription = await subscriptionOr404(db, c.req.param("id"));
    const filter = c.req.query("status");
    const [version, sources, destinations, current, runs, events, replays] = await Promise.all([
      subscription.active_version_id ? db.prepare("SELECT * FROM subscription_versions WHERE id = ?").bind(subscription.active_version_id).first<VersionRow>() : null,
      db.prepare("SELECT s.* FROM subscription_sources ss JOIN sources s ON s.id = ss.source_id WHERE ss.subscription_id = ?").bind(subscription.id).all<SourceRow>(),
      db.prepare("SELECT * FROM destinations WHERE subscription_id = ? ORDER BY created_at").bind(subscription.id).all<DestinationRow>(),
      stepFunnel(db, subscription.id, subscription.active_version_id),
      db.prepare(`SELECT * FROM runs WHERE subscription_id = ? AND replay_id IS NULL ${filter ? "AND status = ?" : ""} ORDER BY started_at DESC LIMIT 40`).bind(...(filter ? [subscription.id, filter] : [subscription.id])).all<RunRow>(),
      db.prepare("SELECT * FROM events WHERE subscription_id = ? AND replay_id IS NULL ORDER BY seq DESC LIMIT 15").bind(subscription.id).all<EventRow>(),
      db.prepare("SELECT r.*, v.version FROM replays r LEFT JOIN subscription_versions v ON v.id = r.subscription_version_id WHERE r.subscription_id = ? ORDER BY r.created_at DESC LIMIT 8").bind(subscription.id).all<Record<string, any>>(),
    ]);
    // A version that was just made active has seen nothing yet. Until it has, show the version
    // that most recently did, and say so, instead of an empty pipeline.
    let funnel = current;
    let earlier: number | undefined;
    if (funnel.length === 0) {
      const last = await db
        .prepare("SELECT r.subscription_version_id AS id, v.version FROM runs r JOIN subscription_versions v ON v.id = r.subscription_version_id WHERE r.subscription_id = ? AND r.replay_id IS NULL ORDER BY r.started_at DESC LIMIT 1")
        .bind(subscription.id)
        .first<{ id: string; version: number }>();
      if (last && last.id !== subscription.active_version_id) {
        funnel = await stepFunnel(db, subscription.id, last.id);
        earlier = last.version;
      }
    }
    // Steps a plan declares are shown even before any run has reached them.
    const declared = version ? (JSON.parse(version.steps) as Array<{ kind: string; label: string }>) : [];
    const steps = funnel.length > 0 ? funnel : [{ index: 0, kind: "match", label: "match", entered: 0, passed: 0, avgMs: 0, tokens: 0 }, ...declared.map((d, i) => ({ index: i + 1, ...d, entered: 0, passed: 0, avgMs: 0, tokens: 0 }))];
    const scale = Math.max(1, ...steps.map((s) => s.entered));
    const versions = await db.prepare("SELECT version FROM subscription_versions WHERE subscription_id = ? ORDER BY version DESC LIMIT 30").bind(subscription.id).all<{ version: number }>();

    return c.html(
      <Page title={subscription.name} at="/">
        <div class="crumbs"><a href="/">Subscriptions</a></div>
        <h1>{subscription.name}</h1>
        <ul class="facts">
          <li><span>State</span><State of={subscription.status} /></li>
          <li><span>Defined in</span>{subscription.kind === "plan" ? "a stored plan" : subscription.kind === "template" ? `template ${version?.handler_ref?.replace("template:", "") ?? ""}` : "code"}</li>
          <li><span>Version</span>{version?.version ?? "none"}{version ? <span class="quiet"> since <When at={version.created_at} /></span> : null}</li>
          <li><span>Keeps observations</span>{subscription.retention_days} days</li>
        </ul>
        <div class="actions">
          <form method="post" action={`/subscriptions/${subscription.name}/${subscription.status === "active" ? "pause" : "resume"}`} class="inline">
            <button class="plain">{subscription.status === "active" ? "Pause subscription" : "Resume subscription"}</button>
          </form>
        </div>

        <h2>Pipeline</h2>
        <div class="flow">
          <div class="ends">
            Reads from{" "}
            {sources.results.map((s, i) => (
              <>{i > 0 ? ", " : ""}<a href={`/sources/${s.id}`}><strong>{describeSource(s.type, JSON.parse(s.config))}</strong></a> <span class="quiet">({s.type}, {s.interval_ms ? `every ${every(s.interval_ms)}` : s.type === "websocket" ? "stream" : "pushed"})</span></>
            ))}
          </div>
          <ol>
            {steps.map((s, i) => (
              <li class={i === steps.length - 1 ? "last" : ""}>
                <div class="name">{s.label}{s.kind === s.label ? null : <small>{s.kind === "match" ? "source conditions" : s.kind}</small>}</div>
                <div class="reach" style={`width:${Math.max(0.5, (s.entered / scale) * 100)}%`} title={`${s.entered} reached this step`}>
                  <i style={`width:${s.entered ? (s.passed / s.entered) * 100 : 0}%`} />
                </div>
                <div class="tally">{s.entered ? <><b>{s.passed}</b> of {s.entered} passed, {s.avgMs} ms{s.tokens ? <>, {s.tokens.toLocaleString("en")} tokens</> : null}</> : "nothing has reached it"}</div>
              </li>
            ))}
          </ol>
          <div class="ends">
            {destinations.results.length === 0 ? "No destinations are configured. Events are still recorded and available to stream." : <>Sends to{" "}
              {destinations.results.map((d, i) => {
                const config = JSON.parse(d.config) as Record<string, any>;
                const where = d.type === "webhook" || d.type === "mcp-webhook" ? new URL(String(config.url)).host : d.type === "handler" ? "onEvent in code" : `${config.binding}${config.name ? ` / ${config.name}` : ""}`;
                return <>{i > 0 ? ", " : ""}<strong>{where}</strong> <span class="quiet">({d.type})</span></>;
              })}</>}
          </div>
        </div>
        <p class="quiet">
          {earlier !== undefined ? `Version ${version?.version} has not seen an observation yet, so this shows version ${earlier}. ` : ""}
          The bars share a scale and show the latest runs for this version. The light part counts observations that reached the step. The solid part counts those that passed.
        </p>

        <h2>Events</h2>
        {events.results.length === 0 ? <p class="empty">Nothing emitted yet.</p> : (
          <div class="scroll"><table>
            <thead><tr><th>When</th><th>Event</th><th>Decision</th><th>What it says</th></tr></thead>
            <tbody>
              {events.results.map((e) => {
                const decision = e.decision ? (JSON.parse(e.decision) as { score: number }) : undefined;
                return <tr><td><When at={e.created_at} /></td><td><a class="id" href={`/events/${e.id}`}>{e.id}</a></td><td>{decision ? decision.score.toFixed(2) : ""}</td><td>{preview(JSON.parse(e.data))}</td></tr>;
              })}
            </tbody>
          </table></div>
        )}

        <h2>Runs</h2>
        <div class="actions" style="margin:0 0 0.7rem">
          {["", "emitted", "filtered", "invalid", "failed"].map((s) => <a href={`/subscriptions/${subscription.name}${s ? `?status=${s}` : ""}#runs`} aria-current={(filter ?? "") === s ? "true" : undefined}>{s || "all"}</a>)}
        </div>
        {runs.results.length === 0 ? <p class="empty" id="runs">No runs{filter ? ` ended as ${filter}` : " yet. A run is recorded each time an observation reaches this subscription"}.</p> : (
          <div class="scroll" id="runs"><table>
            <thead><tr><th>When</th><th>Run</th><th>Outcome</th><th>Why</th><th class="num">Took</th><th class="num">Tokens</th></tr></thead>
            <tbody>
              {runs.results.map((r) => (
                <tr><td><When at={r.started_at} /></td><td><a class="id" href={`/runs/${r.id}`}>{r.id}</a></td><td><State of={r.status} /></td><td>{r.error ?? r.reason ?? ""}</td><td class="num">{r.duration_ms ?? ""}{r.duration_ms !== null ? " ms" : ""}</td><td class="num">{r.tokens || ""}</td></tr>
              ))}
            </tbody>
          </table></div>
        )}

        <h2>Replay</h2>
        <p class="lede">See what any version of this subscription would have emitted from retained observations. Replay doesn’t deliver events.</p>
        <form method="post" action={`/subscriptions/${subscription.name}/replay`} class="actions">
          <label for="version">Version</label>
          <select id="version" name="version">{versions.results.map((v) => <option value={String(v.version)}>{v.version}{v.version === version?.version ? " (current)" : ""}</option>)}</select>
          <label for="from">From</label><input id="from" type="date" name="from" />
          <label for="to">To</label><input id="to" type="date" name="to" />
          <button>Start replay</button>
        </form>
        {replays.results.length > 0 ? (
          <div class="scroll" style="margin-top:1rem"><table>
            <thead><tr><th>Started</th><th>Replay</th><th class="num">Version</th><th>State</th><th class="num">Observations</th><th class="num">Would emit</th><th>Against live</th><th>Against labels</th></tr></thead>
            <tbody>
              {replays.results.map((r) => {
                const s = r.summary ? JSON.parse(r.summary) : undefined;
                return (
                  <tr>
                    <td><When at={r.created_at} /></td><td><a class="id" href={`/replays/${r.id}`}>{r.id}</a></td><td class="num">{r.version}</td><td><State of={r.status} /></td>
                    <td class="num">{r.processed}</td><td class="num">{s?.outcomes?.emitted ?? (s ? 0 : "")}</td>
                    <td>{s?.comparedToLive ? `${s.comparedToLive.newlyEmitted} new, ${s.comparedToLive.noLongerEmitted} dropped` : ""}</td>
                    <td>{s?.evaluation ? `precision ${pct(s.evaluation.precision)}, recall ${pct(s.evaluation.recall)}` : s ? "no labels" : ""}</td>
                  </tr>
                );
              })}
            </tbody>
          </table></div>
        ) : null}
      </Page>,
    );
  });

  app.post("/subscriptions/:id/pause", async (c) => {
    const subscription = await subscriptionOr404(c.env.DB, c.req.param("id"));
    await setStatus(c.env, subscription.id, "paused");
    return c.redirect(`/subscriptions/${subscription.name}`, 303);
  });

  app.post("/subscriptions/:id/resume", async (c) => {
    const subscription = await subscriptionOr404(c.env.DB, c.req.param("id"));
    await setStatus(c.env, subscription.id, "active");
    return c.redirect(`/subscriptions/${subscription.name}`, 303);
  });

  app.post("/subscriptions/:id/replay", async (c) => {
    const form = await c.req.parseBody();
    const replay = await startReplay(c.var.runtime, c.executionCtx, c.req.param("id"), {
      version: Number(form.version) || undefined,
      from: String(form.from || "") || undefined,
      to: form.to ? `${String(form.to)}T23:59:59.999Z` : undefined,
    });
    return c.redirect(`/replays/${replay.id}`, 303);
  });

  app.get("/replays/:id", async (c) => {
    const db = c.env.DB;
    const replay = await db.prepare("SELECT r.*, s.name AS subscription, v.version FROM replays r JOIN subscriptions s ON s.id = r.subscription_id LEFT JOIN subscription_versions v ON v.id = r.subscription_version_id WHERE r.id = ?").bind(c.req.param("id")).first<Record<string, any>>();
    if (!replay) throw new UserError("There is no replay with that id.", 404);
    const runs = await db.prepare("SELECT * FROM runs WHERE replay_id = ? ORDER BY started_at DESC LIMIT 100").bind(replay.id).all<RunRow>();
    const summary = replay.summary ? JSON.parse(replay.summary) : undefined;
    return c.html(
      <Page title="Replay" at="/">
        <div class="crumbs"><a href="/">Subscriptions</a> / <a href={`/subscriptions/${replay.subscription}`}>{replay.subscription}</a></div>
        <h1>Replay of version {replay.version}</h1>
        <p class="lede">What this version would have done with the observations retained{replay.from_ts ? ` from ${replay.from_ts.slice(0, 10)}` : ""}{replay.to_ts ? ` to ${replay.to_ts.slice(0, 10)}` : ""}. Nothing was delivered.</p>
        <ul class="facts">
          <li><span>State</span><State of={replay.status} /></li>
          <li><span>Observations</span>{replay.processed}</li>
          {summary?.outcomes ? Object.entries(summary.outcomes).map(([k, v]) => <li><span>{k}</span>{String(v)}</li>) : null}
          {summary?.tokens ? <li><span>Tokens</span>{summary.tokens.toLocaleString("en")}</li> : null}
        </ul>
        {replay.status !== "complete" && replay.status !== "failed" ? <p class="quiet">Still running. <a href={`/replays/${replay.id}`}>Check again</a></p> : null}
        {summary?.error ? <p class="state bad">{summary.error}</p> : null}
        {summary?.comparedToLive ? (
          <>
            <h2>Against what happened live</h2>
            <ul class="facts">
              <li><span>Would newly emit</span>{summary.comparedToLive.newlyEmitted}</li>
              <li><span>Would no longer emit</span>{summary.comparedToLive.noLongerEmitted}</li>
              <li><span>Emitted both times</span>{summary.comparedToLive.sameEmitted}</li>
              <li><span>Emitted neither time</span>{summary.comparedToLive.sameNotEmitted}</li>
            </ul>
          </>
        ) : null}
        {summary?.evaluation ? (
          <>
            <h2>Against labels</h2>
            <ul class="facts">
              <li><span>Precision</span>{pct(summary.evaluation.precision)}</li>
              <li><span>Recall</span>{pct(summary.evaluation.recall)}</li>
              <li><span>Labelled observations</span>{summary.evaluation.labelled}</li>
              <li><span>Missed</span>{summary.evaluation.falseNegatives}</li>
              <li><span>Wrongly emitted</span>{summary.evaluation.falsePositives}</li>
            </ul>
          </>
        ) : null}
        <h2>Runs</h2>
        {runs.results.length === 0 ? <p class="empty">No retained observations fall within that range.</p> : (
          <div class="scroll"><table>
            <thead><tr><th>Run</th><th>Outcome</th><th>Why</th><th class="num">Took</th></tr></thead>
            <tbody>{runs.results.map((r) => <tr><td><a class="id" href={`/runs/${r.id}`}>{r.id}</a></td><td><State of={r.status} /></td><td>{r.error ?? r.reason ?? ""}</td><td class="num">{r.duration_ms ?? ""} ms</td></tr>)}</tbody>
          </table></div>
        )}
      </Page>,
    );
  });

  // -- runs and events ----------------------------------------------------------------------

  app.get("/runs/:id", async (c) => {
    const db = c.env.DB;
    const run = await db.prepare("SELECT r.*, s.name AS subscription, v.version FROM runs r LEFT JOIN subscriptions s ON s.id = r.subscription_id LEFT JOIN subscription_versions v ON v.id = r.subscription_version_id WHERE r.id = ?").bind(c.req.param("id")).first<RunRow & { subscription: string; version: number }>();
    if (!run) throw new UserError("There is no run with that id.", 404);
    const row = await getObservation(db, run.observation_id);
    const [observation, events, label] = await Promise.all([
      row ? hydrate(c.env, row).catch(() => undefined) : undefined,
      db.prepare("SELECT * FROM events WHERE run_id = ?").bind(run.id).all<EventRow>(),
      db.prepare("SELECT relevant FROM labels WHERE subscription_id = ? AND observation_id = ?").bind(run.subscription_id, run.observation_id).first<{ relevant: number }>(),
    ]);
    const steps = JSON.parse(run.steps) as Array<Record<string, any>>;
    return c.html(
      <Page title="Run" at="/">
        <div class="crumbs"><a href="/">Subscriptions</a> / <a href={`/subscriptions/${run.subscription}`}>{run.subscription}</a></div>
        <h1>{HEADINGS[run.status] ?? "Run"}</h1>
        <p class="lede">{run.error ?? run.reason ?? "One observation, taken through the subscription."}</p>
        <ul class="facts">
          <li><span>Outcome</span><State of={run.status} /></li>
          <li><span>Version</span>{run.version}</li>
          <li><span>Started</span><When at={run.started_at} /></li>
          <li><span>Took</span>{run.duration_ms ?? "?"} ms</li>
          {run.tokens ? <li><span>Tokens</span>{run.tokens}</li> : null}
          {run.attempts > 1 ? <li><span>Attempts</span>{run.attempts}</li> : null}
          {run.replay_id ? <li><span>Part of</span><a href={`/replays/${run.replay_id}`}>a replay</a></li> : null}
        </ul>

        <h2>The observation</h2>
        {row ? (
          <>
            <ul class="facts">
              <li><span>Source</span><a href={`/sources/${row.source_id}`} class="id">{row.source_id}</a></li>
              <li><span>Observed</span><When at={row.observed_at} /></li>
              <li><span>Type</span>{row.content_type}</li>
              {row.url ? <li><span>From</span>{row.url}</li> : null}
            </ul>
            {observation ? <Json value={observation.text.slice(0, 6000)} /> : <p class="quiet">Its content is past retention.</p>}
            <div class="actions">
              <span class="quiet">{label ? `Labelled ${label.relevant ? "relevant" : "not relevant"} for this subscription.` : "Should this subscription have emitted for it?"}</span>
              <form method="post" action={`/runs/${run.id}/label`} class="inline"><input type="hidden" name="relevant" value="1" /><button class="plain">Yes, relevant</button></form>
              <form method="post" action={`/runs/${run.id}/label`} class="inline"><input type="hidden" name="relevant" value="0" /><button class="plain">No, not relevant</button></form>
            </div>
          </>
        ) : <p class="empty">The observation is past retention.</p>}

        <h2>Steps</h2>
        <ol class="trace">
          {steps.map((s) => (
            <li>
              <div class="head">
                <b>{s.label}</b>
                <State of={s.outcome} />
                {s.kind === s.label ? null : <span class="quiet">{s.kind === "match" ? "source conditions" : s.kind}</span>}
                <span class="quiet">{s.cached ? "reused an earlier result" : `${s.ms} ms`}{s.tokens ? `, ${s.tokens} tokens` : ""}</span>
              </div>
              {s.detail?.reason ? <div>{s.detail.reason}</div> : null}
              {s.detail?.error ? <div class="state bad">{s.detail.error}</div> : null}
              {s.output !== undefined && typeof s.output !== "boolean" ? <details><summary>What came out</summary><Json value={s.output} /></details> : null}
              {s.detail && Object.keys(s.detail).some((k) => k !== "reason" && k !== "error") ? <details><summary>Detail</summary><Json value={s.detail} /></details> : null}
            </li>
          ))}
        </ol>

        {events.results.length > 0 ? (
          <>
            <h2>Emitted</h2>
            {events.results.map((e) => <p><a class="id" href={`/events/${e.id}`}>{e.id}</a></p>)}
          </>
        ) : null}
      </Page>,
    );
  });

  app.post("/runs/:id/label", async (c) => {
    const run = await c.env.DB.prepare("SELECT subscription_id, observation_id FROM runs WHERE id = ?").bind(c.req.param("id")).first<{ subscription_id: string; observation_id: string }>();
    if (!run) throw new UserError("There is no run with that id.", 404);
    const form = await c.req.parseBody();
    await c.env.DB.prepare(
      `INSERT INTO labels (subscription_id, observation_id, relevant, created_at) VALUES (?, ?, ?, ?)
       ON CONFLICT (subscription_id, observation_id) DO UPDATE SET relevant = excluded.relevant`,
    ).bind(run.subscription_id, run.observation_id, form.relevant === "1" ? 1 : 0, nowIso()).run();
    return c.redirect(`/runs/${c.req.param("id")}`, 303);
  });

  app.get("/events/:id", async (c) => {
    const db = c.env.DB;
    const event = await db.prepare("SELECT e.*, s.name AS subscription FROM events e LEFT JOIN subscriptions s ON s.id = e.subscription_id WHERE e.id = ?").bind(c.req.param("id")).first<EventRow & { subscription: string }>();
    if (!event) throw new UserError("There is no event with that id.", 404);
    const [observations, deliveries] = await Promise.all([
      eventObservationIds(db, event.id, event.run_id),
      db.prepare("SELECT d.*, t.type AS destination_type, t.config AS destination_config FROM deliveries d LEFT JOIN destinations t ON t.id = d.destination_id WHERE d.event_id = ? ORDER BY d.created_at").bind(event.id).all<DeliveryRow & { destination_type: string | null; destination_config: string | null }>(),
    ]);
    const rows = observations.length ? await db.prepare(`SELECT * FROM observations WHERE id IN (${observations.map(() => "?").join(",")})`).bind(...observations).all<any>() : { results: [] };
    return c.html(
      <Page title="Event" at="/">
        <div class="crumbs"><a href="/">Subscriptions</a> / <a href={`/subscriptions/${event.subscription}`}>{event.subscription}</a></div>
        <h1>Event</h1>
        <ul class="facts">
          <li><span>Emitted</span><When at={event.created_at} /></li>
          <li><span>By version</span>{event.subscription_version}</li>
          <li><span>From</span><a href={`/runs/${event.run_id}`}>this run</a></li>
          {event.decision ? <li><span>Decision score</span>{(JSON.parse(event.decision) as { score: number }).score.toFixed(3)}</li> : null}
          {event.replay_id ? <li><span>Recorded by</span><a href={`/replays/${event.replay_id}`}>a replay</a>, not delivered</li> : null}
        </ul>
        <Json value={JSON.parse(event.data)} />

        <h2>Evidence</h2>
        <p class="lede">The observations this event rests on. Later reports of the same thing are added here instead of emitting again.</p>
        <div class="scroll"><table>
          <thead><tr><th>Observed</th><th>Observation</th><th>Type</th><th>From</th></tr></thead>
          <tbody>{rows.results.map((o: any) => { const e = envelope(o); return <tr><td><When at={e.observedAt} /></td><td class="id">{e.id}</td><td>{e.contentType}</td><td>{e.url ?? String(e.metadata.from ?? e.metadata.author ?? "")}</td></tr>; })}</tbody>
        </table></div>

        <h2>Deliveries</h2>
        {deliveries.results.length === 0 ? <p class="empty">{event.replay_id ? "Replays deliver nothing." : "The subscription had no destinations when it emitted this event."}</p> : (
          <div class="scroll"><table>
            <thead><tr><th>To</th><th>State</th><th class="num">Attempts</th><th>Last answer</th><th>Next attempt</th><th></th></tr></thead>
            <tbody>
              {deliveries.results.map((d) => (
                <tr>
                  <td>{d.destination_type ?? "a removed destination"}</td><td><State of={d.status} /></td><td class="num">{d.attempts}</td>
                  <td>{d.last_error ?? (d.last_status ? `HTTP ${d.last_status}` : d.result ? preview(JSON.parse(d.result)) : "")}</td>
                  <td>{d.next_attempt_at ? <When at={d.next_attempt_at} /> : ""}</td>
                  <td>{d.status !== "delivered" ? <form method="post" action={`/deliveries/${d.id}/retry`} class="inline"><button class="plain">Deliver now</button></form> : null}</td>
                </tr>
              ))}
            </tbody>
          </table></div>
        )}
      </Page>,
    );
  });

  // -- sources ------------------------------------------------------------------------------

  app.get("/sources", async (c) => {
    const sources = await c.env.DB.prepare(
      `SELECT s.*, (SELECT COUNT(*) FROM subscription_sources ss JOIN subscriptions sub ON sub.id = ss.subscription_id AND sub.status = 'active' WHERE ss.source_id = s.id) AS subscriptions,
              (SELECT COUNT(*) FROM observations o WHERE o.source_id = s.id) AS observations
       FROM sources s ORDER BY (s.status IN ('failing', 'stale')) DESC, s.type, s.created_at`,
    ).all<SourceRow & { subscriptions: number; observations: number }>();
    return c.html(
      <Page title="Sources" at="/sources">
        <h1>Sources</h1>
        <p class="lede">Where observations come from. Each distinct source is checked once, however many subscriptions read it.</p>
        {sources.results.length === 0 ? <p class="empty">No sources yet. They show up when a subscription declares them.</p> : (
          <div class="scroll"><table>
            <thead><tr><th>Source</th><th>Kind</th><th>Checked</th><th>Last checked</th><th>Last observation</th><th class="num">Observations</th><th class="num">Subscriptions</th><th>State</th></tr></thead>
            <tbody>
              {sources.results.map((s) => (
                <tr>
                  <td><a href={`/sources/${s.id}`}>{describeSource(s.type, JSON.parse(s.config))}</a>{s.last_error ? <div class="quiet">{s.last_error}</div> : null}</td>
                  <td>{s.type}</td><td>{s.interval_ms ? `every ${every(s.interval_ms)}` : s.type === "websocket" ? "stream" : "pushed"}</td>
                  <td>{s.interval_ms || s.type === "websocket" ? <When at={s.last_checked_at} /> : ""}</td><td><When at={s.last_observed_at} /></td>
                  <td class="num">{s.observations}</td><td class="num">{s.subscriptions}</td>
                  <td><State of={s.status} />{WORDS[s.status] ? <span class="quiet">, {WORDS[s.status]}</span> : null}</td>
                </tr>
              ))}
            </tbody>
          </table></div>
        )}
      </Page>,
    );
  });

  app.get("/sources/:id", async (c) => {
    const db = c.env.DB;
    const source = await db.prepare("SELECT * FROM sources WHERE id = ?").bind(c.req.param("id")).first<SourceRow>();
    if (!source) throw new UserError("There is no source with that id.", 404);
    const [subscriptions, observations, poller, connection] = await Promise.all([
      db.prepare("SELECT sub.name, sub.status, ss.cadence_ms FROM subscription_sources ss JOIN subscriptions sub ON sub.id = ss.subscription_id WHERE ss.source_id = ?").bind(source.id).all<{ name: string; status: string; cadence_ms: number | null }>(),
      db.prepare("SELECT * FROM observations WHERE source_id = ? ORDER BY observed_at DESC LIMIT 30").bind(source.id).all<any>(),
      source.interval_ms ? c.env.SOURCE.getByName(source.id).status().catch(() => null) : null,
      source.type === "websocket" ? c.env.SOURCE.getByName(source.id).connection().catch(() => null) : null,
    ]);
    const config = JSON.parse(source.config) as Record<string, unknown>;
    return c.html(
      <Page title="Source" at="/sources">
        <div class="crumbs"><a href="/sources">Sources</a></div>
        <h1>{describeSource(source.type, config)}</h1>
        <ul class="facts">
          <li><span>Kind</span>{source.type}</li>
          <li><span>State</span><State of={poller?.status ?? source.status} /></li>
          {source.interval_ms ? <li><span>Checked</span>every {every(source.interval_ms)}</li> : <li><span>Arrives</span>{source.type === "websocket" ? "over a WebSocket Subscriptions holds open" : source.type === "webhook" ? `at /in/webhook/${String(config.name)}` : source.type === "email" ? "by Email Routing" : `at /v1/push/${String(config.name)}`}</li>}
          {poller ? <><li><span>Last checked</span><When at={poller.lastCheckedAt} /></li><li><span>Last changed</span><When at={poller.lastChangedAt} /></li><li><span>Next check</span><When at={poller.nextPollAt} /></li><li><span>Items seen</span>{poller.seenItems}</li></> : null}
          {poller?.pendingHandoffs ? <li><span>Waiting to hand off</span>{poller.pendingHandoffs}</li> : null}
          {connection ? <><li><span>Connection</span>{connection.connected ? "connected" : "disconnected"}</li>{connection.connectedAt ? <li><span>Connected since</span><When at={connection.connectedAt} /></li> : null}<li><span>Last message</span><When at={connection.lastMessageAt} /></li><li><span>Messages</span>{connection.messages}</li></> : null}
        </ul>
        {connection?.lastError ?? poller?.lastError ?? source.last_error ? <p class="state bad">{connection?.lastError ?? poller?.lastError ?? source.last_error}</p> : null}
        {source.interval_ms ? <div class="actions"><form method="post" action={`/sources/${source.id}/poll`} class="inline"><button class="plain">Check now</button></form></div> : null}

        <h2>Read by</h2>
        <div class="scroll"><table>
          <thead><tr><th>Subscription</th><th>Asks for</th><th>State</th></tr></thead>
          <tbody>{subscriptions.results.map((s) => <tr><td><a href={`/subscriptions/${s.name}`}>{s.name}</a></td><td>{s.cadence_ms ? `every ${every(s.cadence_ms)}` : "whatever arrives"}</td><td><State of={s.status} /></td></tr>)}</tbody>
        </table></div>

        <h2>Observations</h2>
        {observations.results.length === 0 ? <p class="empty">Nothing observed yet.{source.interval_ms ? " A polled source reports only what is new since it was first checked." : ""}</p> : (
          <div class="scroll"><table>
            <thead><tr><th>Observed</th><th>Observation</th><th>What</th><th class="num">Size</th></tr></thead>
            <tbody>{observations.results.map((o: any) => { const meta = JSON.parse(o.metadata) as Record<string, unknown>; return <tr><td><When at={o.observed_at} /></td><td class="id">{o.id}</td><td>{String(meta.title ?? meta.subject ?? o.url ?? o.item_key).slice(0, 110)}</td><td class="num">{o.size.toLocaleString("en")}</td></tr>; })}</tbody>
          </table></div>
        )}
      </Page>,
    );
  });

  app.post("/sources/:id/poll", async (c) => {
    await c.env.SOURCE.getByName(c.req.param("id")).pollNow();
    return c.redirect(`/sources/${c.req.param("id")}`, 303);
  });

  // -- deliveries ---------------------------------------------------------------------------

  app.get("/deliveries", async (c) => {
    const status = c.req.query("status");
    const rows = await c.env.DB.prepare(
      `SELECT d.*, t.type AS destination_type, s.name AS subscription FROM deliveries d
       LEFT JOIN destinations t ON t.id = d.destination_id LEFT JOIN subscriptions s ON s.id = d.subscription_id
       ${status ? "WHERE d.status = ?" : ""} ORDER BY d.created_at DESC LIMIT 100`,
    ).bind(...(status ? [status] : [])).all<DeliveryRow & { destination_type: string | null; subscription: string }>();
    return c.html(
      <Page title="Deliveries" at="/deliveries">
        <h1>Deliveries</h1>
        <p class="lede">Every event is delivered to each destination separately. One that fails is retried with growing delays, then kept here if it never succeeds.</p>
        <div class="actions" style="margin:0 0 0.9rem">
          {["", "delivered", "failed", "dead", "pending"].map((s) => <a href={`/deliveries${s ? `?status=${s}` : ""}`} aria-current={(status ?? "") === s ? "true" : undefined}>{s === "failed" ? "retrying" : s === "dead" ? "gave up" : s || "all"}</a>)}
        </div>
        {rows.results.length === 0 ? <p class="empty">No deliveries{status ? " in that state" : " yet. Add a destination to a subscription to start receiving its events"}.</p> : (
          <div class="scroll"><table>
            <thead><tr><th>When</th><th>Subscription</th><th>To</th><th>State</th><th class="num">Attempts</th><th>Last answer</th><th>Event</th><th></th></tr></thead>
            <tbody>
              {rows.results.map((d) => (
                <tr>
                  <td><When at={d.created_at} /></td><td><a href={`/subscriptions/${d.subscription}`}>{d.subscription}</a></td><td>{d.destination_type ?? "removed"}</td><td><State of={d.status} /></td>
                  <td class="num">{d.attempts}</td><td>{d.last_error ?? (d.last_status ? `HTTP ${d.last_status}` : "")}</td>
                  <td><a class="id" href={`/events/${d.event_id}`}>{d.event_id}</a></td>
                  <td>{d.status !== "delivered" ? <form method="post" action={`/deliveries/${d.id}/retry`} class="inline"><button class="plain">Deliver now</button></form> : null}</td>
                </tr>
              ))}
            </tbody>
          </table></div>
        )}
      </Page>,
    );
  });

  app.post("/deliveries/:id/retry", async (c) => {
    const id = c.req.param("id");
    const delivery = await c.env.DB.prepare("SELECT event_id FROM deliveries WHERE id = ?").bind(id).first<{ event_id: string }>();
    if (!delivery) throw new UserError("There is no delivery with that id.", 404);
    await c.env.DB.prepare("UPDATE deliveries SET status = 'pending', attempts = 0, next_attempt_at = ?, updated_at = ? WHERE id = ? AND status != 'delivered'").bind(nowIso(), nowIso(), id).run();
    await attemptDelivery(c.var.runtime, id);
    return c.redirect(`/events/${delivery.event_id}`, 303);
  });

  return app;
}

function pct(value: number | null | undefined): string {
  return value === null || value === undefined ? "n/a" : `${Math.round(value * 100)}%`;
}

function preview(data: unknown): string {
  if (typeof data === "string") return data.slice(0, 140);
  if (data && typeof data === "object") {
    const record = data as Record<string, any>;
    const text = record.metadata?.title ?? record.metadata?.subject ?? record.text ?? record.summary ?? record.description ?? record.title;
    if (typeof text === "string") return text.slice(0, 140);
  }
  return JSON.stringify(data).slice(0, 140);
}
