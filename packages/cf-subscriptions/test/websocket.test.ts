import { createExecutionContext, createScheduledController, runDurableObjectAlarm, runInDurableObject, waitOnExecutionContext } from "cloudflare:test";
import { pipe } from "effect";
import { afterEach, expect, it, vi } from "vitest";
import { Plan, Source, Where } from "../src/index";
import { MAX_BODY_CHARS } from "../src/runtime/observations";
import { call, env, eventually, network } from "./helpers";
import worker from "./worker";

afterEach(() => vi.restoreAllMocks());

/**
 * Stands in for a stream served somewhere else. The serving end of each connection is made inside
 * the source's Durable Object, where the fetch happens, so it can only be used from in there.
 */
function firehose(prefix: string) {
  const state = { up: true, connections: [] as Array<WebSocket> };
  const net = network({
    [prefix]: () => {
      if (!state.up) return new Response("down", { status: 503 });
      const pair = new WebSocketPair();
      pair[1].accept();
      state.connections.push(pair[1]);
      return new Response(null, { status: 101, webSocket: pair[0] });
    },
  });
  const within = <T>(source: DurableObjectStub, act: (serving: WebSocket) => T) => runInDurableObject(source, () => act(state.connections.at(-1)!));
  return {
    state,
    net,
    say: (source: DurableObjectStub, ...messages: Array<unknown>) =>
      within(source, (serving) => messages.forEach((message) => serving.send(typeof message === "string" ? message : JSON.stringify(message)))),
    hangUp: (source: DurableObjectStub, code: number) => within(source, (serving) => serving.close(code)),
    /** Resolves with the code the other end closed the latest connection with. */
    closed: (source: DurableObjectStub) => {
      const seen = { code: undefined as number | undefined };
      return within(source, (serving) => serving.addEventListener("close", (event) => void (seen.code = event.code))).then(() => seen);
    },
  };
}

const emitted = async (subscription: string) => (await call("GET", `/v1/subscriptions/${subscription}/events`)).body.events as Array<{ data: { text: string } }>;
/** The ids of the JSON messages a subscription emitted. An event with no steps carries the message as text. */
const ids = async (subscription: string) => (await emitted(subscription)).map((e) => JSON.parse(e.data.text).id as string).sort();

it("connects to a stream once a subscription wants it, and hangs up when none does", async () => {
  const { state, net, say, closed } = firehose("https://firehose.example.com/");
  const trades = Source.websocket({
    url: "wss://firehose.example.com/market",
    headers: { authorization: { secret: "FIREHOSE_TOKEN" } },
    key: "id",
    match: { where: Where.field("data.kind").eq("trade") },
  });

  expect(state.connections).toHaveLength(0);
  const created = await call("POST", "/v1/subscriptions", { name: "trades", plan: pipe(Plan.from(trades), Plan.filter(Where.field("data.size").gte(100))) });
  expect(created.status).toBe(201);

  // Subscribing is what makes the connection, and the request carries the secret the source named.
  expect(state.connections).toHaveLength(1);
  const request = net.to("https://firehose.example.com/market")[0]!;
  expect(request.headers.get("upgrade")).toBe("websocket");
  expect(request.headers.get("authorization")).toBe("Bearer firehose-secret");

  // A second subscription to the same stream shares the connection, with its own conditions.
  await call("POST", "/v1/subscriptions", { name: "everything", plan: Plan.from(Source.websocket({ url: "https://firehose.example.com/market", headers: { authorization: { secret: "FIREHOSE_TOKEN" } }, key: "id" })) });
  expect(state.connections).toHaveLength(1);
  const { sources } = (await call("GET", "/v1/sources")).body;
  expect(sources).toHaveLength(1);
  expect(sources[0]).toMatchObject({ type: "websocket", status: "active", subscriptions: 2, config: { url: "wss://firehose.example.com/market" } });

  const source = env.SOURCE.getByName(sources[0].id);
  // The first message arrives twice, as from a stream that replays on reconnect. One observation.
  await say(source, { id: "t1", kind: "trade", size: 500 }, { id: "t2", kind: "trade", size: 5 }, { id: "q1", kind: "quote", bid: 10 }, "not json at all", { id: "t1", kind: "trade", size: 500 });

  await eventually(async () => {
    expect(await ids("trades")).toEqual(["t1"]);
    expect(await emitted("everything")).toHaveLength(4);
  });
  const detail = (await call("GET", `/v1/sources/${sources[0].id}`)).body;
  expect(detail.connection).toMatchObject({ connected: true, messages: 5, failures: 0 });
  expect((await call("GET", `/v1/observations?source=${sources[0].id}`)).body.observations).toHaveLength(4);

  // Pausing one leaves the connection up for the other. Removing the last one hangs up.
  const closing = await closed(source);
  await call("POST", "/v1/subscriptions/trades/pause");
  expect((await call("GET", `/v1/sources/${sources[0].id}`)).body.connection.connected).toBe(true);
  await call("DELETE", "/v1/subscriptions/everything");
  await eventually(() => expect(closing.code).toBe(1000));
  expect((await call("GET", `/v1/sources/${sources[0].id}`)).body).toMatchObject({ source: { status: "idle" }, connection: { connected: false } });

  // Wanted again: connected again.
  await call("POST", "/v1/subscriptions/trades/resume");
  expect(state.connections).toHaveLength(2);
  await say(source, { id: "t3", kind: "trade", size: 900 });
  await eventually(async () => expect(await ids("trades")).toEqual(["t1", "t3"]));
});

it("reconnects when the stream drops, and reports a stream it cannot reach", async () => {
  const { state, say, hangUp } = firehose("https://flaky.example.com/");
  await call("POST", "/v1/subscriptions", { name: "flaky", plan: Plan.from(Source.websocket({ url: "wss://flaky.example.com/feed" })) });
  const source = (await call("GET", "/v1/sources")).body.sources.find((s: any) => s.config.url === "wss://flaky.example.com/feed");
  const listener = env.SOURCE.getByName(source.id);
  expect(state.connections).toHaveLength(1);

  // The stream goes away and stays away. Each look finds it down; after three it is reported as failing.
  state.up = false;
  await hangUp(listener, 1012);
  await eventually(async () => expect((await listener.connection()).connected).toBe(false));
  for (let i = 0; i < 3; i++) await runDurableObjectAlarm(listener);
  const down = (await call("GET", `/v1/sources/${source.id}`)).body;
  expect(down.source.status).toBe("failing");
  expect(down.connection.lastError).toContain("answered 503");

  // It comes back. The next look connects, and messages flow again.
  state.up = true;
  await runDurableObjectAlarm(listener);
  expect(state.connections).toHaveLength(2);
  await say(listener, "back");
  await eventually(async () => expect((await emitted("flaky")).map((e) => e.data.text)).toEqual(["back"]));
  const up = (await call("GET", `/v1/sources/${source.id}`)).body;
  expect(up).toMatchObject({ source: { status: "active", last_error: null }, connection: { connected: true, failures: 0 } });
});

it("refuses a stream that is not public, or not a WebSocket url", async () => {
  const plan = (url: string) => ({ sources: [{ spec: { type: "websocket", config: { url } } }], steps: [] });
  expect((await call("POST", "/v1/subscriptions", { name: "private", plan: plan("ws://localhost:8787/feed") })).status).toBe(400);
  expect((await call("POST", "/v1/subscriptions", { name: "private", plan: plan("wss://10.0.0.8/feed") })).status).toBe(400);
  expect((await call("POST", "/v1/subscriptions", { name: "private", plan: plan("https://feeds.example.com/feed") })).status).toBe(400);
  expect(() => Source.websocket({ url: "ftp://feeds.example.com/feed" })).toThrow("wss://");
});

it("stays hung up when the hang-up arrives while it is still connecting", async () => {
  // The stream is slow to answer, so the hang-up lands while the connection is still being made.
  let answer!: () => void;
  const answered = new Promise<void>((resolve) => (answer = resolve));
  const seen = { code: undefined as number | undefined };
  const net = network({
    "https://slow.example.com/": async () => {
      await answered;
      const pair = new WebSocketPair();
      pair[1].accept();
      pair[1].addEventListener("close", (event) => void (seen.code = event.code));
      return new Response(null, { status: 101, webSocket: pair[0] });
    },
  });
  const source = env.SOURCE.getByName("slow-stream");
  const listening = source.listen({ sourceId: "slow-stream", config: { url: "wss://slow.example.com/feed" } });
  await eventually(() => expect(net.to("https://slow.example.com/")).toHaveLength(1));
  await source.hangUp();
  answer();
  await listening;

  // The late connection is closed at once, and nothing arranges to connect again.
  await eventually(() => expect(seen.code).toBe(1000));
  expect(await source.connection()).toMatchObject({ connected: false });
  await runInDurableObject(source, async (_, state) => {
    expect(await state.storage.getAlarm()).toBeNull();
    expect(await state.storage.get("listener")).toMatchObject({ stopped: true });
  });
});

it("keeps an oversized message as truncated text", async () => {
  const { say } = firehose("https://big.example.com/");
  await call("POST", "/v1/subscriptions", { name: "big", plan: Plan.from(Source.websocket({ url: "wss://big.example.com/feed", key: "id" })) });
  const source = (await call("GET", "/v1/sources")).body.sources.find((s: any) => s.config.url === "wss://big.example.com/feed");

  // Valid JSON, but too long to keep whole. Cut short, it is no longer JSON, so it is not treated as JSON.
  await say(env.SOURCE.getByName(source.id), { id: "huge", pad: "x".repeat(MAX_BODY_CHARS) });
  const [observation] = await eventually(async () => {
    const { observations } = (await call("GET", `/v1/observations?source=${source.id}`)).body;
    expect(observations).toHaveLength(1);
    return observations;
  });
  expect(observation.contentType).toBe("text/plain");
  expect((await call("GET", `/v1/observations/${observation.id}/content`)).body).toHaveLength(MAX_BODY_CHARS);
});

it("restarts a stream that has gone quiet without saying why", async () => {
  const { state } = firehose("https://quiet.example.com/");
  await call("POST", "/v1/subscriptions", { name: "quiet", plan: Plan.from(Source.websocket({ url: "wss://quiet.example.com/feed" })) });
  const source = (await call("GET", "/v1/sources")).body.sources.find((s: any) => s.config.url === "wss://quiet.example.com/feed");
  const listener = env.SOURCE.getByName(source.id);
  expect(state.connections).toHaveLength(1);

  // The object loses its socket and its alarm with no close event, as when it is evicted, and has not reported in an hour.
  await runInDurableObject(listener as DurableObjectStub, async (instance, state) => {
    (instance as unknown as { live?: unknown }).live = undefined;
    await state.storage.deleteAlarm();
  });
  await env.DB.prepare("UPDATE sources SET last_checked_at = ? WHERE id = ?").bind(new Date(Date.now() - 60 * 60_000).toISOString(), source.id).run();

  // Scheduled maintenance notices and connects again.
  const ctx = createExecutionContext();
  await worker.scheduled!(createScheduledController(), env as never, ctx);
  await waitOnExecutionContext(ctx);
  expect(state.connections).toHaveLength(2);
  expect(await listener.connection()).toMatchObject({ connected: true });
  expect((await call("GET", `/v1/sources/${source.id}`)).body.source).toMatchObject({ status: "active" });
});
