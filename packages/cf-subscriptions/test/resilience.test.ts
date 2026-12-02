import { createExecutionContext, createScheduledController, runDurableObjectAlarm, runInDurableObject, waitOnExecutionContext } from "cloudflare:test";
import { pipe } from "effect";
import { afterEach, expect, it, vi } from "vitest";
import { Destination, Plan, Source } from "../src/index";
import { call, env, eventually, network, rss } from "./helpers";
import { deliver } from "./internals";
import worker from "./worker";

afterEach(() => vi.restoreAllMocks());

const maintain = async () => {
  const ctx = createExecutionContext();
  await worker.scheduled!(createScheduledController(), env as never, ctx);
  await waitOnExecutionContext(ctx);
};

/**
 * The third architecture test from the spec: a source failure, a Worker interruption, or a
 * destination outage does not silently lose an event.
 */
it("keeps delivering to healthy destinations and retries the unreachable one with the same id", async () => {
  let healthy = false;
  const net = network({
    "https://down.example.com/": () => (healthy ? new Response("ok") : new Response("unavailable", { status: 503 })),
    "https://up.example.com/": () => new Response("ok"),
  });
  await call("POST", "/v1/subscriptions", { name: "outage", plan: Plan.from(Source.custom({ name: "outage-feed" })) });
  await call("POST", "/v1/subscriptions/outage/destinations", Destination.webhook("https://down.example.com/hook"));
  await call("POST", "/v1/subscriptions/outage/destinations", Destination.webhook("https://up.example.com/hook"));

  await call("POST", "/v1/push/outage-feed", { body: "something happened" });

  const failed = await eventually(async () => {
    const { deliveries } = (await call("GET", "/v1/deliveries?subscription=outage")).body;
    expect(deliveries.map((d: any) => d.status).sort()).toEqual(["delivered", "failed"]);
    return deliveries.find((d: any) => d.status === "failed");
  });
  // The outage did not hold up the other destination.
  expect(net.to("https://up.example.com/")).toHaveLength(1);
  expect(failed).toMatchObject({ attempts: 1, last_status: 503, last_error: "down.example.com answered 503" });
  expect(Date.parse(failed.next_attempt_at)).toBeGreaterThan(Date.now());

  // The destination recovers. Suppose the retry message was lost as well: the delivery row is
  // still there, overdue, and scheduled maintenance puts it back on the queue.
  healthy = true;
  await env.DB.prepare("UPDATE deliveries SET next_attempt_at = ? WHERE id = ?").bind(new Date(Date.now() - 120_000).toISOString(), failed.id).run();
  await maintain();

  await eventually(async () => {
    const { deliveries } = (await call("GET", "/v1/deliveries?subscription=outage")).body;
    expect(deliveries.map((d: any) => d.status)).toEqual(["delivered", "delivered"]);
  });
  const attempts = net.to("https://down.example.com/");
  expect(attempts.length).toBeGreaterThanOrEqual(2);
  // Every attempt carried the same id, so the receiver can discard a repeat.
  expect(new Set(attempts.map((a) => a.headers.get("webhook-id"))).size).toBe(1);
  expect(net.to("https://up.example.com/")).toHaveLength(1);
});

it("gives up on a destination that never recovers, and says so", async () => {
  network({ "https://gone.example.com/": () => new Response("gone", { status: 410 }) });
  await call("POST", "/v1/subscriptions", { name: "dead-letter", plan: Plan.from(Source.custom({ name: "dead-feed" })) });
  await call("POST", "/v1/subscriptions/dead-letter/destinations", Destination.webhook("https://gone.example.com/hook"));
  await call("POST", "/v1/push/dead-feed", { body: "undeliverable" });

  const delivery = await eventually(async () => {
    const [d] = (await call("GET", "/v1/deliveries?subscription=dead-letter")).body.deliveries;
    expect(d.status).toBe("failed");
    return d;
  });
  // Skip ahead to the last attempt, which the queue would otherwise reach after hours of backoff.
  await env.DB.prepare("UPDATE deliveries SET attempts = 7 WHERE id = ?").bind(delivery.id).run();
  expect(await deliver(delivery.id)).toBe("dead");
  expect((await call("GET", "/v1/health")).body.deliveries).toMatchObject({ dead: 1 });

  // Dead is not deleted: it stays visible and can be retried by hand once the receiver is fixed.
  const [dead] = (await call("GET", "/v1/deliveries?subscription=dead-letter&status=dead")).body.deliveries;
  expect(dead).toMatchObject({ attempts: 8, last_status: 410, next_attempt_at: null });
});

it("reports a failing source, backs off, and picks up what it missed when the source recovers", async () => {
  const FEED = "https://flaky.example.com/feed.xml";
  let mode: "ok" | "down" = "ok";
  let items = [{ id: "1", title: "first" }];
  const net = network({
    [FEED]: () => (mode === "down" ? new Response("oops", { status: 500 }) : rss(items)),
    "https://hooks.example.com/": () => new Response("ok"),
  });
  await call("POST", "/v1/subscriptions", { name: "flaky", plan: pipe(Plan.from(Source.rss({ url: FEED, every: "1 minute" }))) });
  await call("POST", "/v1/subscriptions/flaky/destinations", Destination.webhook("https://hooks.example.com/flaky"));
  const [source] = (await call("GET", "/v1/sources")).body.sources.filter((s: any) => s.config.url === FEED);
  const poller = env.SOURCE.getByName(source.id);
  await eventually(async () => expect((await poller.status()).lastCheckedAt).toBeDefined());

  // The source goes down, and something is published while it is.
  mode = "down";
  items = [{ id: "2", title: "published during the outage" }, ...items];
  for (let i = 0; i < 3; i++) await runDurableObjectAlarm(poller);

  const failing = (await call("GET", `/v1/sources/${source.id}`)).body;
  expect(failing.source).toMatchObject({ status: "failing", consecutive_failures: 3, last_error: "flaky.example.com answered 500" });
  // Each failure pushes the next attempt further out than the normal interval.
  expect(Date.parse(failing.poller.nextPollAt) - Date.now()).toBeGreaterThan(60_000);
  expect(net.to("https://hooks.example.com/")).toHaveLength(0);

  mode = "ok";
  await runDurableObjectAlarm(poller);
  await eventually(() => expect(net.to("https://hooks.example.com/")).toHaveLength(1));
  expect(JSON.parse(net.to("https://hooks.example.com/")[0]!.body).event.data.metadata.title).toBe("published during the outage");
  expect((await call("GET", `/v1/sources/${source.id}`)).body.source).toMatchObject({ status: "active", consecutive_failures: 0, last_error: null });
});

it("finishes a hand-off that was interrupted between finding an item and queueing it", async () => {
  const FEED = "https://interrupted.example.com/feed.xml";
  const net = network({ [FEED]: () => rss([]), "https://hooks.example.com/": () => new Response("ok") });
  await call("POST", "/v1/subscriptions", { name: "interrupted", plan: Plan.from(Source.rss({ url: FEED })) });
  await call("POST", "/v1/subscriptions/interrupted/destinations", Destination.webhook("https://hooks.example.com/interrupted"));
  const [source] = (await call("GET", "/v1/sources")).body.sources.filter((s: any) => s.config.url === FEED);
  const poller = env.SOURCE.getByName(source.id);
  await eventually(async () => expect((await poller.status()).lastCheckedAt).toBeDefined());

  // The state a poll leaves if the Worker dies right after recording a new item: it is in the
  // outbox, marked seen, and nothing downstream has heard of it.
  await runInDurableObject(poller, (_instance, state) => {
    const item = { sourceId: source.id, itemKey: "lost-1", contentType: "text/plain", body: "found just before the crash" };
    state.storage.sql.exec("INSERT INTO outbox (payload) VALUES (?)", JSON.stringify(item));
    state.storage.sql.exec("INSERT INTO seen (key, fingerprint, at) VALUES ('lost-1', 'f', 0)");
  });
  expect((await poller.status()).pendingHandoffs).toBe(1);

  await runDurableObjectAlarm(poller);
  expect((await poller.status()).pendingHandoffs).toBe(0);
  await eventually(() => expect(net.to("https://hooks.example.com/")).toHaveLength(1));
  expect(JSON.parse(net.to("https://hooks.example.com/")[0]!.body).event.data.text).toBe("found just before the crash");
});

it("re-runs an observation whose processing was interrupted", async () => {
  const net = network({ "https://hooks.example.com/": () => new Response("ok") });
  await call("POST", "/v1/subscriptions", { name: "stuck", plan: Plan.from(Source.custom({ name: "stuck-feed" })) });
  await call("POST", "/v1/subscriptions/stuck/destinations", Destination.webhook("https://hooks.example.com/stuck"));
  const pushed = await call("POST", "/v1/push/stuck-feed", { body: "processed twice, delivered once per attempt" });
  await eventually(() => expect(net.to("https://hooks.example.com/")).toHaveLength(1));

  // The state a consumer leaves if it dies mid-run: the run is claimed and never finished.
  const run = (await call("GET", "/v1/subscriptions/stuck/runs")).body.runs[0];
  await env.DB.batch([
    env.DB.prepare("DELETE FROM deliveries WHERE subscription_id = (SELECT id FROM subscriptions WHERE name = 'stuck')"),
    env.DB.prepare("DELETE FROM events WHERE run_id = ?").bind(run.id),
    env.DB.prepare("UPDATE runs SET status = 'running', started_at = ? WHERE id = ?").bind(new Date(Date.now() - 600_000).toISOString(), run.id),
  ]);

  await maintain();
  await eventually(async () => expect((await call("GET", `/v1/runs/${run.id}`)).body.run.status).toBe("emitted"));
  await eventually(() => expect(net.to("https://hooks.example.com/")).toHaveLength(2));
  // Same observation, same run, same event id: the receiver sees a repeat it can recognize.
  const ids = net.to("https://hooks.example.com/").map((r) => JSON.parse(r.body).event.id);
  expect(ids[0]).toBe(ids[1]);
  expect(pushed.body.observationIds).toHaveLength(1);
});
