import { runDurableObjectAlarm } from "cloudflare:test";
import { pipe } from "effect";
import { afterEach, expect, it, vi } from "vitest";
import { Destination, Plan, Source, verifySignature, Where } from "../src/index";
import { call, env, eventually, network, rss } from "./helpers";

afterEach(() => vi.restoreAllMocks());

/**
 * The first architecture test from the spec: two subscriptions consuming the same source, applying
 * different rules, and delivering to different destinations.
 */
it("fetches a shared source once and delivers each subscription's events independently", async () => {
  const FEED = "https://feeds.example.com/security.xml";
  let items = [{ id: "old", title: "An old entry" }];
  const net = network({
    [FEED]: () => rss(items),
    "https://hooks.example.com/": () => new Response("ok"),
  });

  const feed = (every: string) => Source.rss({ url: FEED, every });
  const advisories = await call("POST", "/v1/subscriptions", {
    name: "advisories",
    plan: pipe(Plan.from(feed("1 minute")), Plan.filter(Where.field("data.title").contains("advisory"))),
  });
  const releases = await call("POST", "/v1/subscriptions", {
    name: "releases",
    plan: pipe(Plan.from(feed("10 minutes")), Plan.filter(Where.field("data.title").matches("^release"))),
  });
  expect(advisories.status).toBe(201);
  expect(releases.status).toBe(201);

  const hookA = await call("POST", `/v1/subscriptions/advisories/destinations`, Destination.webhook("https://hooks.example.com/a"));
  const hookB = await call("POST", `/v1/subscriptions/releases/destinations`, Destination.webhook("https://hooks.example.com/b"));
  expect(hookA.body.secret).toMatch(/^whsec_/);

  // One source, polled at the faster of the two cadences.
  const { sources } = (await call("GET", "/v1/sources")).body;
  expect(sources).toHaveLength(1);
  expect(sources[0]).toMatchObject({ type: "rss", interval_ms: 60_000, subscriptions: 2 });

  // A new source is polled straight away. That first poll is the baseline: what is already in
  // the feed is not news.
  const poller = env.SOURCE.getByName(sources[0].id);
  await eventually(async () => expect((await poller.status()).lastCheckedAt).toBeDefined());
  expect((await call("GET", "/v1/observations")).body.observations).toHaveLength(0);

  items = [{ id: "a1", title: "Security advisory for libfoo" }, { id: "r1", title: "Release 2.0 is out" }, ...items];
  expect(await runDurableObjectAlarm(poller)).toBe(true);

  await eventually(() => {
    expect(net.to("https://hooks.example.com/a")).toHaveLength(1);
    expect(net.to("https://hooks.example.com/b")).toHaveLength(1);
  });

  // Two polls, two fetches, however many subscriptions consume the feed.
  expect(net.to(FEED)).toHaveLength(2);

  const [a] = net.to("https://hooks.example.com/a");
  const [b] = net.to("https://hooks.example.com/b");
  expect(JSON.parse(a!.body).event.data.metadata.title).toBe("Security advisory for libfoo");
  expect(JSON.parse(b!.body).event.data.metadata.title).toBe("Release 2.0 is out");

  // Each delivery is signed with its own destination's key.
  expect(await verifySignature(hookA.body.secret, a!.headers, a!.body)).toBe(true);
  expect(await verifySignature(hookB.body.secret, a!.headers, a!.body)).toBe(false);

  // Every observation has a run per subscription, and each run says why it ended as it did.
  const runs = (await call("GET", "/v1/subscriptions/advisories/runs")).body.runs;
  expect(runs.map((r: any) => r.status).sort()).toEqual(["emitted", "filtered"]);
  expect(runs.find((r: any) => r.status === "filtered").reason).toBe("filter: condition not met");

  const deliveries = (await call("GET", "/v1/deliveries?subscription=advisories")).body.deliveries;
  expect(deliveries).toMatchObject([{ status: "delivered", attempts: 1, last_status: 200 }]);
});
