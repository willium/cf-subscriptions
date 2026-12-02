import { exports } from "cloudflare:workers";
import { Effect, pipe, Stream } from "effect";
import { expect, it } from "vitest";
import { Plan, Source, Subscriptions } from "../src/index";
import { call, eventually, TOKEN } from "./helpers";

const client = Subscriptions.client({
  url: "https://subscriptions.test",
  token: TOKEN,
  fetch: ((input: RequestInfo | URL, init?: RequestInit) => exports.default.fetch(new Request(input as RequestInfo, init))) as typeof fetch,
});

it("streams a subscription's events live, and catches a late subscriber up from a cursor", async () => {
  const created = await Effect.runPromise(
    Subscriptions.create({ name: "ticker", plan: Plan.from(Source.custom({ name: "ticker" })) }).pipe(Effect.provide(client)),
  );
  expect(created.version).toBe(1);

  // Emitted with nobody connected. The subscription does not need a listener to run.
  await Effect.runPromise(Subscriptions.push("ticker", { body: "one" }).pipe(Effect.provide(client)));

  const collected = Effect.runPromise(
    Subscriptions.events<{ text: string }>("ticker").pipe(Stream.take(3), Stream.runCollect, Effect.provide(client)),
  );
  // Give the stream a moment to connect, then emit two more.
  await new Promise((r) => setTimeout(r, 300));
  await call("POST", "/v1/push/ticker", { body: "two" });
  await call("POST", "/v1/push/ticker", { body: "three" });

  const events = await collected;
  expect(events.map((e) => e.data.text).sort()).toEqual(["one", "three", "two"]);
  expect(events[0]!.data.text).toBe("one");
  expect(events.every((e) => e.observationIds.length === 1)).toBe(true);

  // A subscriber that has seen the first event resumes after it.
  const rest = await Effect.runPromise(
    Subscriptions.events<{ text: string }>("ticker", { cursor: events[0]!.seq }).pipe(Stream.take(2), Stream.runCollect, Effect.provide(client)),
  );
  expect(rest.map((e) => e.data.text).sort()).toEqual(["three", "two"]);
});

it("pushes events over a WebSocket, and announces when an event gains evidence", async () => {
  await call("POST", "/v1/subscriptions", { name: "wire", plan: pipe(Plan.from(Source.custom({ name: "wire" })), Plan.deduplicate({ by: "data.story" })) });
  const response = await exports.default.fetch(
    new Request("https://subscriptions.test/v1/subscriptions/wire/events", { headers: { authorization: `Bearer ${TOKEN}`, upgrade: "websocket" } }),
  );
  expect(response.status).toBe(101);
  const socket = response.webSocket!;
  const messages: Array<any> = [];
  socket.accept();
  socket.addEventListener("message", (event) => void messages.push(JSON.parse(event.data as string)));

  const first = await call("POST", "/v1/push/wire", { json: { story: "harbour-fire", outlet: "wire" } });
  await eventually(() => expect(messages).toHaveLength(1));
  expect(messages[0]).toMatchObject({ type: "event", event: { observationIds: first.body.observationIds } });

  // A second outlet reports the same story. Nothing new is emitted; the first event is updated.
  const second = await call("POST", "/v1/push/wire", { json: { story: "harbour-fire", outlet: "daily" } });
  await eventually(() => expect(messages).toHaveLength(2));
  expect(messages[1].type).toBe("event.updated");
  expect(messages[1].seq).toBe(messages[0].seq);
  expect(messages[1].event.id).toBe(messages[0].event.id);
  expect(messages[1].event.observationIds.sort()).toEqual([first.body.observationIds[0], second.body.observationIds[0]].sort());
  socket.close();
});
