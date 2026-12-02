import { beforeAll, beforeEach, expect, it } from "vitest";
import { handled, model, scripted } from "./fixtures";
import { call, env, eventually, network, rss } from "./helpers";

const advisory = { package: "libfoo", affectedVersions: ["<1.2.3"], fixedVersion: "1.2.3", description: "Remote code execution in the parser" };

beforeAll(async () => {
  network({ "https://feeds.example.com/": () => rss([]) });
  const synced = await call("POST", "/v1/sync");
  expect(synced.body.subscriptions).toEqual([{ name: "software-security", version: 1, created: true }]);
});

beforeEach(() => model.reset());

const github = (delivery: string, body: unknown) => call("POST", "/in/webhook/github", body, { "x-github-delivery": delivery, "x-github-event": "security_advisory" });
const runs = async () => (await call("GET", "/v1/subscriptions/software-security/runs")).body.runs as Array<any>;
const runFor = async (observationId: string) => eventually(async () => {
  const run = (await runs()).find((r) => r.observation_id === observationId && r.status !== "running");
  expect(run).toBeDefined();
  return (await call("GET", `/v1/runs/${run.id}`)).body;
});

it("learns a code-defined subscription's sources from its stream, without running it", async () => {
  const { sources, subscription, destinations } = (await call("GET", "/v1/subscriptions/software-security")).body;
  expect(subscription).toMatchObject({ kind: "code", status: "active", retention_days: 30 });
  expect(sources.map((s: any) => [s.type, s.status, s.interval_ms]).sort()).toEqual([
    // A custom source: declared, matched and processed here, fed from somewhere else.
    ["custom", "active", null],
    ["email", "active", null],
    ["rss", "active", 30_000],
    ["webhook", "active", null],
  ]);
  expect(destinations.map((d: any) => d.type).sort()).toEqual(["agent", "handler"]);
  expect(model.calls).toHaveLength(0);

  // Nothing changed, so syncing again does not create a version.
  expect((await call("POST", "/v1/sync")).body.subscriptions).toEqual([{ name: "software-security", version: 1, created: false }]);
});

it("runs the stream on an observation and hands the event to an agent and to onEvent", async () => {
  model.respond = scripted(advisory, 0.93);
  const pushed = await github("d-1", { text: "libfoo before 1.2.3 allows remote code execution" });
  expect(pushed.status).toBe(202);

  const { run, events } = await runFor(pushed.body.observationIds[0]);
  expect(run.status).toBe("emitted");
  expect(run.tokens).toBe(160);
  expect(run.steps.map((s: any) => [s.kind, s.label, s.outcome])).toEqual([
    ["match", "match", "passed"],
    ["deduplicate", "deduplicate", "passed"],
    ["extract", "clairic", "passed"],
    ["custom", "affects-us", "passed"],
    ["decide", "clef", "passed"],
  ]);
  expect(events).toHaveLength(1);
  expect(events[0].data).toEqual(advisory);
  expect(events[0].decision).toMatchObject({ score: 0.93, label: "yes" });

  // Clairic was asked for typed fields derived from the Effect Schema.
  const clairic = model.calls.find((c) => c.model === "@cf/cloudflare/clairic")!;
  expect(clairic.input.fields).toEqual({
    package: { type: "text", instructions: "The affected package" },
    affectedVersions: { type: "list", items: "text" },
    fixedVersion: { type: "text" },
    description: { type: "text" },
  });

  // The agent got the event and the instructions as separate arguments, and returned a receipt.
  const agent = env.AGENT.getByName("security-agent") as unknown as { received(): Promise<Array<any>> };
  await eventually(async () => expect(await agent.received()).toHaveLength(1));
  const [received] = await agent.received();
  expect(received!.event.data).toEqual(advisory);
  expect(received!.options.prompt).toContain("Do not merge or deploy");
  expect(handled.map((e) => e.data.package)).toEqual(["libfoo"]);

  const deliveries = (await call("GET", `/v1/events/${events[0].id}`)).body.deliveries;
  expect(deliveries.map((d: any) => [d.destination_type, d.status]).sort()).toEqual([["agent", "delivered"], ["handler", "delivered"]]);
  expect(JSON.parse(deliveries.find((d: any) => d.destination_type === "agent").result)).toEqual({ accepted: true, operationId: events[0].id });
});

it("does not repeat a run when the same webhook is delivered twice", async () => {
  model.respond = scripted(advisory, 0.93);
  const first = await github("d-2", { text: "left-pad is compromised" });
  await runFor(first.body.observationIds[0]);
  const before = (await runs()).length;
  const calls = model.calls.length;

  const again = await github("d-2", { text: "left-pad is compromised" });
  expect(again.body.observationIds).toEqual(first.body.observationIds);
  await new Promise((r) => setTimeout(r, 300));
  expect((await runs()).length).toBe(before);
  expect(model.calls.length).toBe(calls);
});

it("attaches a second report of the same thing to the first event instead of emitting again", async () => {
  model.respond = scripted(advisory, 0.93);
  const body = { text: "CVE-2026-1 in libfoo" };
  const first = await github("d-3", body);
  const original = await runFor(first.body.observationIds[0]);

  // A different delivery carrying identical content.
  const second = await github("d-4", body);
  expect(second.body.observationIds[0]).not.toBe(first.body.observationIds[0]);
  const duplicate = await runFor(second.body.observationIds[0]);
  expect(duplicate.run).toMatchObject({ status: "filtered", reason: "deduplicate: already seen" });

  const event = (await call("GET", `/v1/events/${original.events[0].id}`)).body.event;
  expect(event.observationIds.sort()).toEqual([first.body.observationIds[0], second.body.observationIds[0]].sort());
});

it("tells a model's unusable answer apart from a decision not to emit", async () => {
  // Clairic could not find a required field. That is not the same as "not relevant".
  model.respond = scripted({ ...advisory, package: null }, 0.93);
  const invalid = await runFor((await github("d-5", { text: "something vague happened" })).body.observationIds[0]);
  expect(invalid.run).toMatchObject({ status: "invalid", reason: "The input does not determine: package" });

  // Clef said no. That is a decision.
  model.respond = scripted(advisory, 0.2);
  const declined = await runFor((await github("d-6", { text: "libfoo typo fix" })).body.observationIds[0]);
  expect(declined.run).toMatchObject({ status: "filtered", reason: "clef: score 0.200 is below 0.7" });

  // Our own deterministic check ran before the decision model, and stopped it being called.
  model.reset();
  model.respond = scripted({ ...advisory, package: "not-ours" }, 0.99);
  const unaffected = await runFor((await github("d-7", { text: "not-ours has a bug" })).body.observationIds[0]);
  expect(unaffected.run).toMatchObject({ status: "filtered", reason: "affects-us: returned false" });
  expect(model.calls.map((c) => c.model)).toEqual(["@cf/cloudflare/clairic"]);
});

it("retries a failed run from its last completed step", async () => {
  let clef = 0;
  model.respond = (name) => {
    if (name.endsWith("/clairic")) return scripted(advisory, 0)(name);
    if (clef++ === 0) throw new Error("Workers AI is unavailable");
    return { answers: { q: { noul: 0.9 } } };
  };
  const pushed = await github("d-8", { text: "libfoo again, differently worded" });
  const { run } = await runFor(pushed.body.observationIds[0]).then(async (first) => {
    expect(first.run).toMatchObject({ status: "failed", error: "Workers AI is unavailable" });
    // The queue redelivers after a short delay.
    return eventually(async () => {
      const again = (await call("GET", `/v1/runs/${first.run.id}`)).body;
      expect(again.run.status).toBe("emitted");
      return again;
    }, 15_000);
  });
  expect(run.attempts).toBe(2);
  // Extraction succeeded the first time and was not paid for twice.
  expect(model.calls.filter((c) => c.model.endsWith("/clairic"))).toHaveLength(1);
  expect(run.steps.find((s: any) => s.label === "clairic").cached).toBe(true);
});

it("matches what is pushed to a custom source", async () => {
  model.respond = scripted(advisory, 0.9);
  const post = (json: unknown) => call("POST", "/v1/push/researchers", { json });
  const ignored = await post({ author: "researcher1", text: "nice weather today" });
  const repost = await post({ author: "researcher1", text: "vulnerability in libfoo", isRepost: true });
  const matched = await post({ author: "researcher1", text: "New vulnerability in libfoo parser" });

  expect((await runFor(ignored.body.observationIds[0])).run).toMatchObject({ status: "filtered", reason: "text not matched" });
  expect((await runFor(repost.body.observationIds[0])).run).toMatchObject({ status: "filtered", reason: "condition not met" });
  expect((await runFor(matched.body.observationIds[0])).run.status).toBe("emitted");
});
