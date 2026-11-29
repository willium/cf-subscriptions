import { exports } from "cloudflare:workers";
import { Effect, Stream } from "effect";
import { expect, it } from "vitest";
import { Plan, Source, Watches } from "../src/index";
import { call, TOKEN } from "./helpers";

const client = Watches.client({
  url: "https://watches.test",
  token: TOKEN,
  fetch: ((input: RequestInfo | URL, init?: RequestInit) => exports.default.fetch(new Request(input as RequestInfo, init))) as typeof fetch,
});

it("streams a watch's events live, and catches a late subscriber up from a cursor", async () => {
  const created = await Effect.runPromise(
    Watches.create({ name: "ticker", plan: Plan.from(Source.custom({ name: "ticker" })) }).pipe(Effect.provide(client)),
  );
  expect(created.version).toBe(1);

  // Emitted with nobody connected. The watch does not need a listener to run.
  await Effect.runPromise(Watches.push("custom", "ticker", { body: "one" }).pipe(Effect.provide(client)));

  const collected = Effect.runPromise(
    Watches.events<{ text: string }>("ticker").pipe(Stream.take(3), Stream.runCollect, Effect.provide(client)),
  );
  // Give the subscription a moment to connect, then emit two more.
  await new Promise((r) => setTimeout(r, 300));
  await call("POST", "/v1/push/custom/ticker", { body: "two" });
  await call("POST", "/v1/push/custom/ticker", { body: "three" });

  const events = await collected;
  expect(events.map((e) => e.data.text).sort()).toEqual(["one", "three", "two"]);
  expect(events[0]!.data.text).toBe("one");
  expect(events.every((e) => e.observationIds.length === 1)).toBe(true);

  // A subscriber that has seen the first event resumes after it.
  const rest = await Effect.runPromise(
    Watches.events<{ text: string }>("ticker", { cursor: events[0]!.seq }).pipe(Stream.take(2), Stream.runCollect, Effect.provide(client)),
  );
  expect(rest.map((e) => e.data.text).sort()).toEqual(["three", "two"]);
});
