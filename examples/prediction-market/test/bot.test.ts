import { env, exports } from "cloudflare:workers";
import { beforeAll, expect, it, vi } from "vitest";
import type { BondTrader } from "../src/trader";

const TOKEN = "test-token";

async function call<T = any>(method: string, path: string, body?: unknown): Promise<T> {
  const response = await exports.default.fetch(
    new Request(`https://bond.test${path}`, {
      method,
      headers: { authorization: `Bearer ${TOKEN}`, ...(body === undefined ? {} : { "content-type": "application/json" }) },
      body: body === undefined ? undefined : JSON.stringify(body),
    }),
  );
  return (await response.json()) as T;
}

const ledger = () => call<{ decisions: Array<any>; positions: Array<any> }>("GET", "/bot/ledger");

/** Pushes a post as the given account and waits for the subscription, and the bot if it was woken, to finish with it. */
async function post(from: string, text: string, itemKey?: string) {
  const before = (await ledger()).decisions.length;
  const { observationIds } = await call("POST", "/v1/push/social", { json: { text }, metadata: { from }, itemKey });
  const run = await vi.waitFor(
    async () => {
      const { runs } = await call("GET", "/v1/subscriptions/next-james-bond/runs");
      const found = runs.find((r: any) => r.observation_id === observationIds[0] && r.status !== "running");
      expect(found).toBeDefined();
      return found;
    },
    { timeout: 10_000, interval: 50 },
  );
  if (run.status === "emitted") await vi.waitFor(async () => expect((await ledger()).decisions.length).toBe(before + 1), { timeout: 10_000, interval: 50 });
  return run as { status: string; reason: string | null };
}

beforeAll(async () => {
  // The feeds and the 007.com page are polled on their own schedule; give them nothing new.
  vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
    const url = new Request(input as RequestInfo).url;
    if (url.includes("007.com")) return new Response("<html><main>News</main></html>", { headers: { "content-type": "text/html" } });
    return new Response(`<?xml version="1.0"?><rss version="2.0"><channel><title>Feed</title></channel></rss>`, { headers: { "content-type": "application/rss+xml" } });
  });
  await call("POST", "/v1/sync");
});

it("trades on a corroborated report, adds on the official announcement, and records every decision", async () => {
  // A fan blog is not an outlet the bot trusts, however sure it sounds.
  expect(await post("@bondfanblog", "It is happening: Callum Turner set to play James Bond, sources say!")).toMatchObject({
    status: "filtered",
    reason: "trusted-report-of-an-actor: returned false",
  });

  // One outlet's exclusive: noted, not traded on.
  expect(await post("@Deadline", "EXCLUSIVE: Callum Turner in final talks to play James Bond, sources say")).toMatchObject({
    status: "filtered",
    reason: "official-or-corroborated: returned false",
  });

  // A second outlet: corroborated. Belief 0.7, so 40% of the $250 limit at the 0.18 ask.
  expect(await post("@Variety", "Callum Turner set to play James Bond, sources say")).toMatchObject({ status: "emitted" });

  // A denial about someone else stops at the extraction's verdict.
  expect(await post("@THR", "Henry Cavill denies he is the next James Bond: not me")).toMatchObject({ status: "filtered" });

  // The franchise announces it. Belief 0.97: the rest of the limit.
  expect(await post("@007", "Callum Turner is James Bond.")).toMatchObject({ status: "emitted" });

  // The same words again, as a repost: a new item, but the subscription has seen this content.
  const repost = await post("@007", "Callum Turner is James Bond.", "repost-1");
  expect(repost.status).toBe("filtered");
  expect(repost.reason).toMatch(/^deduplicate/);

  // More coverage after the fact wakes the bot, which is already at its limit.
  expect(await post("@Deadline", "Callum Turner set to play James Bond in Denis Villeneuve's film, sources say")).toMatchObject({ status: "emitted" });

  const { decisions, positions } = await ledger();
  expect(decisions.map((d) => [d.action, d.contracts, d.price, d.belief]).reverse()).toEqual([
    ["buy", 555, 0.18, 0.7],
    ["buy", 833, 0.18, 0.97],
    ["skip", 0, null, 0.85],
  ]);
  expect(decisions[0].reason).toMatch(/Already holding \$249\.84/);
  expect(positions).toEqual([{ outcome: "callumturner", contracts: 1388, cost: expect.closeTo(249.84, 5) }]);
});

it("returns the same decision when Subscriptions retries a delivery", async () => {
  const trader = env.BondTrader.getByName("retry-test") as DurableObjectStub<BondTrader>;
  const event = {
    id: "evt_retry",
    subscriptionId: "s",
    subscriptionVersion: 1,
    createdAt: new Date().toISOString(),
    observationIds: ["obs_1"],
    data: { actor: "Jacob Elordi", official: true, outlets: 1, outlet: "007", headline: "Jacob Elordi is James Bond." },
  };
  const first = await trader.onSubscriptionEvent(event);
  const again = await trader.onSubscriptionEvent(event);
  expect(again).toEqual(first);
  expect(first).toMatchObject({ action: "buy", contracts: 2083, price: 0.12 });
  expect((await trader.ledger()).positions).toEqual([{ outcome: "jacobelordi", contracts: 2083, cost: expect.closeTo(249.96, 5) }]);
});

it("does not trade on an actor the market does not list", async () => {
  const trader = env.BondTrader.getByName("unlisted-test") as DurableObjectStub<BondTrader>;
  const decision = await trader.onSubscriptionEvent({
    id: "evt_unlisted",
    subscriptionId: "s",
    subscriptionVersion: 1,
    createdAt: new Date().toISOString(),
    observationIds: ["obs_2"],
    data: { actor: "Tom Holland", official: true, outlets: 1, outlet: "007", headline: "Tom Holland is James Bond." },
  });
  expect(decision).toMatchObject({ action: "skip", reason: "No outcome for Tom Holland in this market" });
});
