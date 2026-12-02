import { runInDurableObject } from "cloudflare:test";
import { env, exports } from "cloudflare:workers";
import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { extractHandle, type RawXNotification, toSignal } from "../src/signal";
import { X_BRIDGE_URL } from "../src/source";
import { modelCalls } from "./worker";

const TOKEN = "test-token";

async function call<T = any>(method: string, path: string, body?: unknown): Promise<{ status: number; body: T }> {
  const response = await exports.default.fetch(
    new Request(`https://x-push.test${path}`, {
      method,
      headers: {
        authorization: `Bearer ${TOKEN}`,
        ...(body === undefined ? {} : { "content-type": "application/json" }),
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    }),
  );
  return { status: response.status, body: (await response.json()) as T };
}

async function settledRuns(subscription: string, count: number): Promise<Array<any>> {
  return vi.waitFor(
    async () => {
      const { runs } = (await call("GET", `/v1/subscriptions/${subscription}/runs`)).body;
      const done = runs.filter((r: any) => r.status !== "running");
      expect(done).toHaveLength(count);
      return done;
    },
    { timeout: 10_000, interval: 50 },
  );
}

const delivered: Array<{ url: string; body: any }> = [];

/**
 * Stands in for the Mac bridge behind its tunnel: accepts the connection Subscriptions makes and
 * keeps the serving end. That end is created inside the source's Durable Object, where the
 * connection is made, so the test reaches it with `runInDurableObject`.
 */
const bridge = { connections: [] as Array<{ serving: WebSocket; authorization: string | null }> };

beforeAll(async () => {
  vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
    const request = new Request(input as RequestInfo, init as RequestInit);
    if (request.url === X_BRIDGE_URL.replace(/^ws/, "http")) {
      const pair = new WebSocketPair();
      pair[1].accept();
      bridge.connections.push({ serving: pair[1], authorization: request.headers.get("authorization") });
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    if (request.url.startsWith("https://hooks.example.com/")) {
      delivered.push({ url: request.url, body: JSON.parse(await request.text()) });
      return new Response("ok");
    }
    throw new Error(`Unexpected outbound fetch to ${request.url}`);
  });
  const synced = await call("POST", "/v1/sync");
  expect(synced.status).toBe(200);
});

afterEach(() => {
  modelCalls.length = 0;
});

it("normalizes browser push notifications into messages of the stream", () => {
  expect(extractHandle("Deadline (@DEADLINE) posted")).toBe("@deadline");
  expect(extractHandle("No handle here")).toBeUndefined();

  const signal = toSignal({
    title: "Cloudflare (@Cloudflare) posted",
    body: "Announcing Subscriptions",
    url: "https://x.com/Cloudflare/status/42",
    tag: "tweet-42",
  });
  expect(signal).toEqual({
    id: "tweet-42",
    title: "Cloudflare (@Cloudflare) posted",
    text: "Announcing Subscriptions",
    handle: "@cloudflare",
    url: "https://x.com/Cloudflare/status/42",
  });
});

it("subscribes to the bridge's stream once, and fans each notification out to independent subscriptions and a live WebSocket", async () => {
  // Syncing the two code-defined subscriptions is what made Subscriptions connect: once, for both.
  expect(bridge.connections).toHaveLength(1);
  expect(bridge.connections[0]!.authorization).toBe("Bearer bridge-token");

  // Add a 3rd subscriber at runtime via template — the local bridge does not change.
  const created = await call("POST", "/v1/templates/x-account-topic/instances", {
    name: "cf-launches",
    input: { handles: ["@cloudflare"], question: "Does this announce a product launch?" },
  });
  expect(created.status).toBe(201);

  // Connect a live WebSocket subscriber to the runtime-created subscription.
  const wsResponse = await exports.default.fetch(
    new Request("https://x-push.test/v1/subscriptions/cf-launches/events", {
      headers: { authorization: `Bearer ${TOKEN}`, upgrade: "websocket" },
    }),
  );
  expect(wsResponse.status).toBe(101);
  const socket = wsResponse.webSocket!;
  const liveMessages: Array<any> = [];
  socket.accept();
  socket.addEventListener("message", (event) => void liveMessages.push(JSON.parse(event.data as string)));

  // The runtime subscriber reads the same stream, so it shares the connection that is already open.
  expect(bridge.connections).toHaveLength(1);
  const { sources } = (await call("GET", "/v1/sources")).body;
  expect(sources).toHaveLength(1);
  expect(sources[0]).toMatchObject({ type: "websocket", subscriptions: 3, config: { url: X_BRIDGE_URL } });
  const source = env.SOURCE.getByName(sources[0].id);

  // What the bridge does when a notification fires: write it to whoever is connected.
  const notify = (notif: RawXNotification) => runInDurableObject(source, () => bridge.connections[0]!.serving.send(JSON.stringify(toSignal(notif))));

  // 1. Breaking news from @deadline → only `x-breaking-news` emits.
  await notify({
      title: "Deadline (@DEADLINE) posted",
      body: "EXCLUSIVE: Studio confirms lead cast for the next franchise film.",
      url: "https://x.com/DEADLINE/status/1001",
      tag: "tweet-1001",
    });

  // 2. Security alert from a researcher → only `x-security-tips` emits (with Clairic extraction).
  await notify({
      title: "Researcher (@sec_research) posted",
      body: "Active RCE vulnerability (CVE-2026-4242) in libfoo before 2.1.0.",
      url: "https://x.com/sec_research/status/1002",
      tag: "tweet-1002",
    });

  // 3. Product launch from @cloudflare → only the runtime-added `cf-launches` emits (and pushes over WS).
  await notify({
      title: "Cloudflare (@Cloudflare) posted",
      body: "Announcing Cloudflare Subscriptions: observe anything, run code when it matters.",
      url: "https://x.com/Cloudflare/status/1003",
      tag: "tweet-1003",
    });

  // 4. Casual chatter from an unfollowed/unrelated account → filtered at step 0 by all three, 0 model calls.
  modelCalls.length = 0;
  await notify({
      title: "Coffee Fan (@coffee_fan) posted",
      body: "Great espresso this morning!",
      url: "https://x.com/coffee_fan/status/1004",
      tag: "tweet-1004",
    });

  const [breakingRuns, securityRuns, cfRuns] = await Promise.all([
    settledRuns("x-breaking-news", 4),
    settledRuns("x-security-tips", 4),
    settledRuns("cf-launches", 4),
  ]);

  expect(breakingRuns.filter((r) => r.status === "emitted")).toHaveLength(1);
  expect(securityRuns.filter((r) => r.status === "emitted")).toHaveLength(1);
  expect(cfRuns.filter((r) => r.status === "emitted")).toHaveLength(1);

  // Check that webhook deliveries went to each subscription's own destination.
  await vi.waitFor(() => expect(delivered).toHaveLength(2), { timeout: 5_000, interval: 50 });
  const breakingHook = delivered.find((d) => d.url === "https://hooks.example.com/breaking-news");
  const securityHook = delivered.find((d) => d.url === "https://hooks.example.com/security-tips");
  expect(breakingHook?.body.event.data).toMatchObject({ handle: "@deadline" });
  expect(securityHook?.body.event.data).toMatchObject({ product: "libfoo", cve: "CVE-2026-4242" });

  // Live WebSocket received the @cloudflare launch event immediately.
  await vi.waitFor(() => expect(liveMessages).toHaveLength(1), { timeout: 5_000, interval: 50 });
  expect(liveMessages[0]).toMatchObject({ type: "event", event: { data: { handle: "@cloudflare" } } });

  // The same notification again, as the bridge replays it after a reconnect: no extra runs or deliveries.
  const beforeCalls = modelCalls.length;
  await notify({
    title: "Deadline (@DEADLINE) posted",
    body: "EXCLUSIVE: Studio confirms lead cast for the next franchise film.",
    url: "https://x.com/DEADLINE/status/1001",
    tag: "tweet-1001",
  });
  await new Promise((r) => setTimeout(r, 250));
  expect((await call("GET", "/v1/subscriptions/x-breaking-news/runs")).body.runs).toHaveLength(4);
  expect(modelCalls.length).toBe(beforeCalls);

  socket.close();
});
