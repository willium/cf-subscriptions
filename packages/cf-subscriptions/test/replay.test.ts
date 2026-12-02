import { pipe } from "effect";
import { afterEach, expect, it, vi } from "vitest";
import { Destination, Plan, Source, Where } from "../src/index";
import { call, eventually, network } from "./helpers";

afterEach(() => vi.restoreAllMocks());

/**
 * The second architecture test from the spec: change a subscription definition at runtime, then replay
 * previous observations through it without triggering external actions.
 */
it("changes a subscription without a deploy and replays history through the new version, delivering nothing", async () => {
  const net = network({ "https://hooks.example.com/": () => new Response("ok") });
  const news = Source.custom({ name: "newsroom" });

  const created = await call("POST", "/v1/subscriptions", {
    name: "announcements",
    plan: pipe(Plan.from(news), Plan.filter(Where.field("text").contains("price"))),
  });
  expect(created.body.version).toBe(1);
  await call("POST", "/v1/subscriptions/announcements/destinations", Destination.webhook("https://hooks.example.com/newsroom"));

  const stories = ["Acme raises its price by 10%", "Acme opens a new office", "Acme announces a product launch", "Price cuts across the Acme range"];
  const ids: Array<string> = [];
  for (const body of stories) ids.push((await call("POST", "/v1/push/newsroom", { body })).body.observationIds[0]);

  await eventually(async () => {
    const runs = (await call("GET", "/v1/subscriptions/announcements/runs")).body.runs;
    expect(runs.filter((r: any) => r.status !== "running")).toHaveLength(4);
  });
  expect(net.to("https://hooks.example.com/")).toHaveLength(2);

  // What a person says the subscription should have caught: the launch, and one of the two price stories.
  await call("PUT", `/v1/subscriptions/announcements/labels/${ids[0]}`, { relevant: true });
  await call("PUT", `/v1/subscriptions/announcements/labels/${ids[1]}`, { relevant: false });
  await call("PUT", `/v1/subscriptions/announcements/labels/${ids[2]}`, { relevant: true });
  await call("PUT", `/v1/subscriptions/announcements/labels/${ids[3]}`, { relevant: false });

  // A new definition, by API call. No deploy.
  const changed = await call("PUT", "/v1/subscriptions/announcements", {
    plan: pipe(Plan.from(news), Plan.filter(Where.any(Where.field("text").contains("launch"), Where.field("text").contains("raises")))),
  });
  expect(changed.body).toMatchObject({ version: 2, changed: true });

  const started = await call("POST", "/v1/subscriptions/announcements/replay", { from: "2020-01-01", version: 2 });
  expect(started.status).toBe(202);
  const replay = await eventually(async () => {
    const status = (await call("GET", `/v1/replays/${started.body.id}`)).body;
    expect(status.status).toBe("complete");
    return status;
  }, 15_000);

  expect(replay.summary).toMatchObject({
    observations: 4,
    missingContent: 0,
    outcomes: { emitted: 2, filtered: 2 },
    // Version 2 would have caught the launch, which version 1 missed, and dropped the price cuts.
    comparedToLive: { newlyEmitted: 1, noLongerEmitted: 1, sameEmitted: 1, sameNotEmitted: 1, notSeenLive: 0 },
    evaluation: { labelled: 4, truePositives: 2, falsePositives: 0, falseNegatives: 0, trueNegatives: 2, precision: 1, recall: 1 },
  });

  // Nothing left the building, and the live event history is untouched.
  expect(net.to("https://hooks.example.com/")).toHaveLength(2);
  expect((await call("GET", "/v1/subscriptions/announcements/events")).body.events).toHaveLength(2);
  const replayed = (await call("GET", `/v1/subscriptions/announcements/events?replay=${started.body.id}`)).body.events;
  expect(replayed.map((e: any) => e.data.text).sort()).toEqual(["Acme announces a product launch", "Acme raises its price by 10%"]);
  expect((await call("GET", "/v1/deliveries?subscription=announcements")).body.deliveries).toHaveLength(2);

  // Replaying the original version reproduces what happened live, and scores worse against the labels.
  const original = await call("POST", "/v1/subscriptions/announcements/replay", { version: 1 });
  const baseline = await eventually(async () => {
    const status = (await call("GET", `/v1/replays/${original.body.id}`)).body;
    expect(status.status).toBe("complete");
    return status;
  }, 15_000);
  expect(baseline.summary.comparedToLive).toMatchObject({ sameEmitted: 2, sameNotEmitted: 2, newlyEmitted: 0, noLongerEmitted: 0 });
  expect(baseline.summary.evaluation).toMatchObject({ precision: 0.5, recall: 0.5 });

  // Replays are dry runs. There is no way to ask for one that delivers.
  const live = await call("POST", "/v1/subscriptions/announcements/replay", { dryRun: false });
  expect(live.status).toBe(400);

  // New observations are processed by the new version.
  await call("POST", "/v1/push/newsroom", { body: "Another launch from Acme" });
  await eventually(() => expect(net.to("https://hooks.example.com/")).toHaveLength(3));
});
