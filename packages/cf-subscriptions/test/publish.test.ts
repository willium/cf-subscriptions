import { exports } from "cloudflare:workers";
import { expect, it } from "vitest";
import { Plan, Publisher, Source } from "../src/index";
import { call, eventually, TOKEN } from "./helpers";

const viaWorker = ((input: RequestInfo | URL, init?: RequestInit) => exports.default.fetch(new Request(input as RequestInfo, init))) as typeof fetch;
const config = { url: "https://subscriptions.test", token: TOKEN, fetch: viaWorker };

const emitted = async (subscription: string) => (await call("GET", `/v1/subscriptions/${subscription}/events`)).body.events as Array<{ data: { text: string } }>;

it("takes records from a publisher that connects before anything subscribes, and keeps them", async () => {
  expect((await call("GET", "/v1/streams/early")).status).toBe(404);

  const publisher = await Publisher.connect(config, "early");
  const first = await publisher.publish({ body: "said to an empty room" });
  expect(first).toMatchObject({ duplicate: false });
  expect(first.observationId).toMatch(/^obs_/);

  const stream = (await call("GET", "/v1/streams/early")).body;
  expect(stream).toMatchObject({ name: "early", status: "idle", subscriptions: [] });
  expect(stream.publishers).toHaveLength(1);
  expect(stream.publishers[0].records).toBe(1);

  // A subscription that arrives later reads the same stream, with no change to the publisher.
  await call("POST", "/v1/subscriptions", { name: "late", plan: Plan.from(Source.custom({ name: "early" })) });
  await publisher.publish({ body: "said to a listener" });
  await eventually(async () => expect((await emitted("late")).map((e) => e.data.text)).toEqual(["said to a listener"]));

  // What was published before it existed is retained, and a replay runs it through.
  const stored = (await call("GET", `/v1/observations?source=${stream.id}`)).body.observations;
  expect(stored).toHaveLength(2);

  publisher.close();
  expect(publisher.state).toBe("closed");
  await eventually(async () => expect((await call("GET", "/v1/streams/early")).body.publishers).toHaveLength(0));
  await expect(publisher.publish({ body: "too late" })).rejects.toMatchObject({ message: "The publisher is closed" });
});

it("fans one publisher out to every subscription on the stream, and acknowledges a repeat as a duplicate", async () => {
  await call("POST", "/v1/subscriptions", { name: "fan-a", plan: Plan.from(Source.custom({ name: "fan", match: { contains: "alpha" } })) });
  await call("POST", "/v1/subscriptions", { name: "fan-b", plan: Plan.from(Source.custom({ name: "fan" })) });

  const publisher = await Publisher.connect(config, "fan");
  const writer = publisher.writable.getWriter();
  await writer.write({ itemKey: "1", json: { text: "alpha" } });
  await writer.write({ itemKey: "2", json: { text: "beta" } });

  await eventually(async () => {
    expect(await emitted("fan-a")).toHaveLength(1);
    expect(await emitted("fan-b")).toHaveLength(2);
  });

  const again = await publisher.publish({ itemKey: "1", json: { text: "alpha" } });
  expect(again.duplicate).toBe(true);
  await new Promise((r) => setTimeout(r, 200));
  expect(await emitted("fan-b")).toHaveLength(2);

  // A record the stream cannot take is refused on its own; the socket stays up for the next one.
  await expect(publisher.publish({})).rejects.toMatchObject({ message: "Provide body or json" });
  expect((await publisher.publish({ body: "still here" })).duplicate).toBe(false);
  await writer.close();
  expect(publisher.state).toBe("closed");
});

it("speaks plain frames to a socket that authenticates by subprotocol, and refuses one that does not", async () => {
  const upgrade = (protocols?: string) =>
    exports.default.fetch(new Request("https://subscriptions.test/v1/streams/raw", { headers: { upgrade: "websocket", ...(protocols ? { "sec-websocket-protocol": protocols } : {}) } }));

  expect((await upgrade()).status).toBe(401);
  expect((await upgrade(`cf-subscriptions.publish.v1, bearer.${btoa("wrong")}`)).status).toBe(401);
  expect((await call("GET", "/v1/streams/raw")).status).toBe(404);

  const response = await upgrade(`cf-subscriptions.publish.v1, bearer.${btoa(TOKEN).replace(/=+$/, "")}`);
  expect(response.status).toBe(101);
  expect(response.headers.get("sec-websocket-protocol")).toBe("cf-subscriptions.publish.v1");
  const socket = response.webSocket!;
  const replies: Array<any> = [];
  socket.accept();
  socket.addEventListener("message", (event) => void replies.push(event.data === "pong" ? "pong" : JSON.parse(event.data as string)));

  socket.send("ping");
  socket.send(JSON.stringify({ seq: 7, json: { n: 1 } }));
  socket.send("not json");
  await eventually(() => expect(replies).toHaveLength(3));
  expect(replies).toContainEqual("pong");
  expect(replies).toContainEqual({ ack: 7, observationId: expect.stringMatching(/^obs_/), duplicate: false });
  expect(replies).toContainEqual({ error: "A frame is one JSON record", seq: null, retryable: false });
  socket.close();

  expect((await call("POST", "/v1/streams/Not%20A%20Name", { body: "x" })).status).toBe(400);
  expect((await call("GET", "/v1/streams")).body.streams.map((s: { name: string }) => s.name)).toContain("raw");
});
