import { runDurableObjectAlarm } from "cloudflare:test";
import { exports } from "cloudflare:workers";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MCP_EVENTS_CAPABILITY, MCP_PROTOCOL_VERSION, MCP_SUBSCRIPTION_ID_META, Plan, Source, verifySignature } from "../src/index";
import { expire } from "../src/runtime/api";
import { call, env, eventually, network, TOKEN } from "./helpers";

const HARNESS_SECRET = "whsec_dGVzdC1oYXJuZXNzLXNlY3JldC0zMi1ieXRlcy1rZXk=";
const ROTATED_SECRET = "whsec_cm90YXRlZC1oYXJuZXNzLXNlY3JldC0zMi1ieXRlcyE=";

afterEach(() => {
  vi.restoreAllMocks();
});

async function rpc<T = any>(
  method: string,
  params?: Record<string, unknown>,
  options: { id?: string | number; headers?: Record<string, string>; token?: string } = {},
): Promise<{ status: number; headers: Headers; body: { jsonrpc: string; id: unknown; result?: T; error?: { code: number; message: string; data?: any } } }> {
  const response = await exports.default.fetch(
    new Request("https://subscriptions.test/mcp", {
      method: "POST",
      headers: {
        ...(options.token === "" ? {} : { authorization: `Bearer ${options.token ?? TOKEN}` }),
        "content-type": "application/json",
        "mcp-protocol-version": MCP_PROTOCOL_VERSION,
        ...options.headers,
      },
      body: JSON.stringify({ jsonrpc: "2.0", id: options.id ?? 1, method, ...(params === undefined ? {} : { params }) }),
    }),
  );
  const body = (await response.json()) as any;
  return { status: response.status, headers: response.headers, body };
}

describe("MCP Events (io.modelcontextprotocol/events)", () => {
  it("authenticates /mcp, advertises the events capability, and validates Mcp-Name", async () => {
    const denied = await rpc("server/discover", undefined, { token: "" });
    expect(denied.status).toBe(401);

    const discovered = await rpc("server/discover");
    expect(discovered.status).toBe(200);
    expect(discovered.headers.get("mcp-protocol-version")).toBe(MCP_PROTOCOL_VERSION);
    expect(discovered.body.result).toMatchObject({
      resultType: "complete",
      supportedVersions: [MCP_PROTOCOL_VERSION],
      capabilities: { [MCP_EVENTS_CAPABILITY]: {} },
      _meta: { "io.modelcontextprotocol/serverInfo": { name: "cf-subscriptions" } },
    });

    const init = await rpc("initialize", { protocolVersion: "2025-11-25" });
    expect(init.body.result).toMatchObject({
      protocolVersion: "2025-11-25",
      capabilities: { [MCP_EVENTS_CAPABILITY]: {} },
    });

    const mismatch = await rpc("events/poll", { name: "software-security" }, { headers: { "mcp-name": "other-event" } });
    expect(mismatch.status).toBe(400);
    expect(mismatch.body.error?.code).toBe(-32020);
  });

  it("discovers code subscriptions, plan subscriptions, and parameterized templates in events/list", async () => {
    await call("POST", "/v1/subscriptions", { name: "mcp-plan-alerts", plan: Plan.from(Source.custom({ name: "mcp-plan-alerts" })) });

    const listed = await rpc<{ resultType: string; events: Array<any> }>("events/list");
    expect(listed.body.result?.resultType).toBe("complete");
    const byName = new Map(listed.body.result!.events.map((e) => [e.name, e]));

    expect(byName.get("software-security")).toMatchObject({
      name: "software-security",
      description: "Credible vulnerabilities affecting our dependencies.",
      delivery: ["poll", "push", "webhook"],
      inputSchema: { type: "object", properties: {}, additionalProperties: false },
      payloadSchema: {
        type: "object",
        properties: expect.objectContaining({ package: expect.objectContaining({ type: "string" }) }),
      },
    });

    expect(byName.get("page-monitor")).toMatchObject({
      name: "page-monitor",
      description: "Watch pages for mentions of a keyword.",
      delivery: ["poll", "push", "webhook"],
      inputSchema: {
        type: "object",
        properties: expect.objectContaining({
          pages: expect.objectContaining({ type: "array" }),
          keyword: expect.objectContaining({ type: "string" }),
        }),
        required: expect.arrayContaining(["pages", "keyword"]),
      },
    });

    expect(byName.get("mcp-plan-alerts")).toMatchObject({
      name: "mcp-plan-alerts",
      delivery: ["poll", "push", "webhook"],
    });
  });

  it("polls events with cursors, pagination, and start-from-now semantics", async () => {
    await call("POST", "/v1/subscriptions", { name: "mcp-poll-feed", plan: Plan.from(Source.custom({ name: "mcp-poll-feed" })) });
    await call("POST", "/v1/push/mcp-poll-feed", { body: "before-subscribe" });
    await eventually(async () => {
      const { body } = await call("GET", "/v1/subscriptions/mcp-poll-feed/events");
      expect(body.events).toHaveLength(1);
    });

    // `cursor: null` starts from now — does not replay the old event.
    const initial = await rpc("events/poll", { name: "mcp-poll-feed", cursor: null }, { headers: { "mcp-name": "mcp-poll-feed" } });
    expect(initial.body.result).toMatchObject({
      resultType: "complete",
      events: [],
      truncated: false,
      hasMore: false,
    });
    const startCursor = initial.body.result.cursor as string;
    expect(Number(startCursor)).toBeGreaterThan(0);

    // Emit two new events.
    await call("POST", "/v1/push/mcp-poll-feed", { body: "first-new" });
    await call("POST", "/v1/push/mcp-poll-feed", { body: "second-new" });
    await eventually(async () => {
      const { body } = await call("GET", "/v1/subscriptions/mcp-poll-feed/events");
      expect(body.events).toHaveLength(3);
    });

    // Paginate 1 event at a time.
    const page1 = await rpc("events/poll", { name: "mcp-poll-feed", cursor: startCursor, maxEvents: 1 });
    expect(page1.body.result.events).toHaveLength(1);
    expect(page1.body.result.hasMore).toBe(true);
    expect(page1.body.result.events[0]).toMatchObject({
      name: "mcp-poll-feed",
      data: expect.objectContaining({ text: "first-new" }),
    });

    const page2 = await rpc("events/poll", { name: "mcp-poll-feed", cursor: page1.body.result.cursor, maxEvents: 10 });
    expect(page2.body.result.events).toHaveLength(1);
    expect(page2.body.result.hasMore).toBe(false);
    expect(page2.body.result.events[0].data.text).toBe("second-new");

    // Caught up: polling with latest cursor returns empty.
    const caughtUp = await rpc("events/poll", { name: "mcp-poll-feed", cursor: page2.body.result.cursor });
    expect(caughtUp.body.result.events).toEqual([]);
    expect(caughtUp.body.result.cursor).toBe(page2.body.result.cursor);
  });

  it("streams live events and heartbeats over SSE via events/stream", async () => {
    await call("POST", "/v1/subscriptions", { name: "mcp-stream-feed", plan: Plan.from(Source.custom({ name: "mcp-stream-feed" })) });
    await call("POST", "/v1/push/mcp-stream-feed", { body: "backlog-item" });
    await eventually(async () => {
      const { body } = await call("GET", "/v1/subscriptions/mcp-stream-feed/events");
      expect(body.events).toHaveLength(1);
    });

    const controller = new AbortController();
    const response = await exports.default.fetch(
      new Request("https://subscriptions.test/mcp", {
        method: "POST",
        signal: controller.signal,
        headers: {
          authorization: `Bearer ${TOKEN}`,
          "content-type": "application/json",
          accept: "text/event-stream",
          "mcp-name": "mcp-stream-feed",
        },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: "stream-42",
          method: "events/stream",
          params: { name: "mcp-stream-feed", cursor: "0", heartbeatMs: 120 },
        }),
      }),
    );
    expect(response.status).toBe(200);
    expect(response.headers.get("content-type")).toContain("text/event-stream");

    const notifications: Array<any> = [];
    const reader = response.body!.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    const readLoop = (async () => {
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });
          const frames = buffer.split("\n\n");
          buffer = frames.pop() ?? "";
          for (const frame of frames) {
            const line = frame.split("\n").find((l) => l.startsWith("data: "));
            if (line) notifications.push(JSON.parse(line.slice(6)));
          }
        }
      } catch {
        // Aborted once test collected expected notifications.
      }
    })();

    // Expect `active` + caught-up backlog event.
    await eventually(() => expect(notifications.length).toBeGreaterThanOrEqual(2));
    expect(notifications[0]).toMatchObject({
      jsonrpc: "2.0",
      method: "notifications/events/active",
      params: { heartbeatMs: 120, truncated: false, _meta: { [MCP_SUBSCRIPTION_ID_META]: "stream-42" } },
    });
    expect(notifications[1]).toMatchObject({
      jsonrpc: "2.0",
      method: "notifications/events/event",
      params: {
        name: "mcp-stream-feed",
        data: expect.objectContaining({ text: "backlog-item" }),
        _meta: expect.objectContaining({ [MCP_SUBSCRIPTION_ID_META]: "stream-42" }),
      },
    });

    // Push a live event while connected and also wait for a heartbeat.
    await call("POST", "/v1/push/mcp-stream-feed", { body: "live-wake" });
    await eventually(() => {
      expect(notifications.some((n) => n.method === "notifications/events/event" && n.params.data.text === "live-wake")).toBe(true);
      expect(notifications.some((n) => n.method === "notifications/events/heartbeat")).toBe(true);
    });

    controller.abort();
    await reader.cancel().catch(() => undefined);
    await readLoop;
  });

  it("wakes a remote harness via signed webhooks, supports challenge verification, refresh, catch-up, expiry, and unsubscribe", async () => {
    await call("POST", "/v1/subscriptions", { name: "mcp-harness-wake", plan: Plan.from(Source.custom({ name: "mcp-harness-wake" })) });

    // Validation errors.
    const httpUrl = await rpc("events/subscribe", {
      name: "mcp-harness-wake",
      delivery: { mode: "webhook", url: "http://harness.example.com/hook", secret: HARNESS_SECRET },
    });
    expect(httpUrl.body.error?.code).toBe(-32602);

    const badSecret = await rpc("events/subscribe", {
      name: "mcp-harness-wake",
      delivery: { mode: "webhook", url: "https://harness.example.com/hook", secret: "not-a-whsec" },
    });
    expect(badSecret.body.error?.code).toBe(-32602);

    // Challenge verification failure returns -32027 (CallbackEndpointError).
    let activeSecret = HARNESS_SECRET;
    let challengeMode: "ok" | "wrong" | "500" = "wrong";
    const receivedEvents: Array<{ headers: Headers; body: string; parsed: any }> = [];

    const net = network({
      "https://harness.example.com/mcp-hook": async (request, body) => {
        const parsed = JSON.parse(body);
        if (parsed.type === "verification") {
          expect(request.headers.get("webhook-id")).toMatch(/^msg_verification_/);
          expect(request.headers.get("x-mcp-subscription-id")).toMatch(/^dst_/);
          expect(await verifySignature(activeSecret, request.headers, body)).toBe(true);
          if (challengeMode === "500") return new Response("boom", { status: 500 });
          if (challengeMode === "wrong") return Response.json({ challenge: "wrong-nonce" });
          return Response.json({ challenge: parsed.challenge });
        }
        receivedEvents.push({ headers: request.headers, body, parsed });
        return Response.json({ ok: true });
      },
    });

    const wrongChallenge = await rpc("events/subscribe", {
      name: "mcp-harness-wake",
      delivery: { mode: "webhook", url: "https://harness.example.com/mcp-hook", secret: HARNESS_SECRET },
    });
    expect(wrongChallenge.body.error?.code).toBe(-32027);
    expect(wrongChallenge.body.error?.data?.reason).toBe("challenge_failed");

    challengeMode = "500";
    const serverErr = await rpc("events/subscribe", {
      name: "mcp-harness-wake",
      delivery: { mode: "webhook", url: "https://harness.example.com/mcp-hook", secret: HARNESS_SECRET },
    });
    expect(serverErr.body.error?.code).toBe(-32027);
    expect(serverErr.body.error?.data?.reason).toBe("http_5xx");

    // Emit an event before subscribing so we can also test cursor catch-up.
    await call("POST", "/v1/push/mcp-harness-wake", { body: "pre-existing" });
    await eventually(async () => {
      const { body } = await call("GET", "/v1/subscriptions/mcp-harness-wake/events");
      expect(body.events).toHaveLength(1);
    });

    // Successful subscribe with cursor "0" catches up the missed event.
    challengeMode = "ok";
    const sub1 = await rpc("events/subscribe", {
      name: "mcp-harness-wake",
      delivery: { mode: "webhook", url: "https://harness.example.com/mcp-hook", secret: HARNESS_SECRET },
      cursor: "0",
      ttlMs: 120_000,
    });
    expect(sub1.body.result).toMatchObject({
      resultType: "complete",
      id: expect.stringMatching(/^dst_/),
      refreshBefore: expect.any(String),
      truncated: false,
    });
    const subId = sub1.body.result.id as string;

    // Catch-up event was delivered and signed with the client's secret.
    await eventually(() => expect(receivedEvents).toHaveLength(1));
    const first = receivedEvents[0]!;
    expect(first.headers.get("x-mcp-subscription-id")).toBe(subId);
    expect(first.headers.get("webhook-id")).toBe(first.parsed.eventId);
    expect(await verifySignature(HARNESS_SECRET, first.headers, first.body)).toBe(true);
    expect(first.parsed).toMatchObject({
      name: "mcp-harness-wake",
      data: expect.objectContaining({ text: "pre-existing" }),
      cursor: expect.any(String),
    });

    // Management API must never expose `secret_enc`.
    const detail = await call("GET", "/v1/subscriptions/mcp-harness-wake");
    const mcpDest = detail.body.destinations.find((d: any) => d.id === subId);
    expect(mcpDest).toBeDefined();
    expect(mcpDest.type).toBe("mcp-webhook");
    expect(mcpDest.secret_enc).toBeUndefined();

    // Idempotent refresh with rotated secret keeps the same subscription id.
    activeSecret = ROTATED_SECRET;
    const sub2 = await rpc("events/subscribe", {
      name: "mcp-harness-wake",
      delivery: { mode: "webhook", url: "https://harness.example.com/mcp-hook", secret: ROTATED_SECRET },
      ttlMs: 300_000,
    });
    expect(sub2.body.result.id).toBe(subId);

    // Live event wakes the harness signed with the rotated secret.
    await call("POST", "/v1/push/mcp-harness-wake", { body: "incident-p1" });
    await eventually(() => expect(receivedEvents).toHaveLength(2));
    const second = receivedEvents[1]!;
    expect(await verifySignature(ROTATED_SECRET, second.headers, second.body)).toBe(true);
    expect(await verifySignature(HARNESS_SECRET, second.headers, second.body)).toBe(false);
    expect(second.parsed.data.text).toBe("incident-p1");

    // Expiry: once `expires_at` is in the past, events are not delivered and `expire()` prunes the row.
    await env.DB.prepare("UPDATE destinations SET expires_at = ? WHERE id = ?")
      .bind(new Date(Date.now() - 10_000).toISOString(), subId)
      .run();
    await call("POST", "/v1/push/mcp-harness-wake", { body: "after-expiry" });
    await eventually(async () => {
      const { body } = await call("GET", "/v1/subscriptions/mcp-harness-wake/events");
      expect(body.events).toHaveLength(3);
    });
    expect(receivedEvents).toHaveLength(2);
    await expire(env);
    const remaining = await env.DB.prepare("SELECT id FROM destinations WHERE id = ?").bind(subId).first();
    expect(remaining).toBeNull();

    // Re-subscribe then explicitly unsubscribe.
    const sub3 = await rpc("events/subscribe", {
      name: "mcp-harness-wake",
      delivery: { mode: "webhook", url: "https://harness.example.com/mcp-hook", secret: ROTATED_SECRET },
    });
    expect(sub3.body.result.id).toBe(subId);

    const unsub = await rpc("events/unsubscribe", {
      name: "mcp-harness-wake",
      delivery: { url: "https://harness.example.com/mcp-hook" },
    });
    expect(unsub.body.result).toEqual({ resultType: "complete" });

    // Second unsubscribe returns NotFound (-32023).
    const unsubAgain = await rpc("events/unsubscribe", {
      name: "mcp-harness-wake",
      delivery: { url: "https://harness.example.com/mcp-hook" },
    });
    expect(unsubAgain.body.error?.code).toBe(-32023);

    const beforeCount = receivedEvents.length;
    await call("POST", "/v1/push/mcp-harness-wake", { body: "after-unsub" });
    await eventually(async () => {
      const { body } = await call("GET", "/v1/subscriptions/mcp-harness-wake/events");
      expect(body.events).toHaveLength(4);
    });
    expect(receivedEvents).toHaveLength(beforeCount);
    expect(net.to("https://harness.example.com/mcp-hook").length).toBeGreaterThanOrEqual(5);
  });

  it("instantiates a parameterized template when a harness subscribes with arguments", async () => {
    const delivered: Array<any> = [];
    let pageHtml = "<html><head><title>Pricing</title></head><body><p>Starter plan $10</p></body></html>";

    network({
      "https://pricing.example.com/plans": () => new Response(pageHtml, { headers: { "content-type": "text/html" } }),
      "https://agent.example.com/mcp": async (_req, body) => {
        const parsed = JSON.parse(body);
        if (parsed.type === "verification") return Response.json({ challenge: parsed.challenge });
        delivered.push(parsed);
        return Response.json({ ok: true });
      },
    });

    // Invalid template arguments are rejected with -32602.
    const invalid = await rpc("events/subscribe", {
      name: "page-monitor",
      arguments: { pages: "not-an-array" },
      delivery: { mode: "webhook", url: "https://agent.example.com/mcp", secret: HARNESS_SECRET },
    });
    expect(invalid.body.error?.code).toBe(-32602);

    // Subscribing to the template instantiates it and registers the webhook.
    const sub = await rpc("events/subscribe", {
      name: "page-monitor",
      arguments: { pages: ["https://pricing.example.com/plans"], keyword: "enterprise" },
      delivery: { mode: "webhook", url: "https://agent.example.com/mcp", secret: HARNESS_SECRET },
    });
    expect(sub.body.result?.resultType).toBe("complete");

    const source = await env.DB.prepare("SELECT id FROM sources WHERE json_extract(config, '$.url') = ?")
      .bind("https://pricing.example.com/plans")
      .first<{ id: string }>();
    expect(source).not.toBeNull();

    // Wait for the initial baseline poll to finish, then update the page and trigger the next poll.
    const poller = env.SOURCE.getByName(source!.id);
    await eventually(async () => expect((await poller.status()).lastCheckedAt).toBeDefined());
    pageHtml = "<html><head><title>Pricing</title></head><body><p>New Enterprise tier launched</p></body></html>";
    await runDurableObjectAlarm(poller);

    await eventually(() => expect(delivered).toHaveLength(1));
    expect(delivered[0]).toMatchObject({
      name: "page-monitor",
      data: { url: "https://pricing.example.com/plans", title: "Pricing" },
    });
  });
});
