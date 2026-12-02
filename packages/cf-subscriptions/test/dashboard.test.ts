import { exports } from "cloudflare:workers";
import { pipe } from "effect";
import { afterEach, expect, it, vi } from "vitest";
import { Destination, Plan, Source, Where } from "../src/index";
import { call, eventually, network, TOKEN } from "./helpers";

afterEach(() => vi.restoreAllMocks());

const page = async (path: string, init: RequestInit = {}, cookie = `subscriptions_token=${TOKEN}`) => {
  const response = await exports.default.fetch(new Request(`https://subscriptions.test${path}`, { redirect: "manual", ...init, headers: { cookie, ...(init.headers ?? {}) } }));
  return { status: response.status, location: response.headers.get("location"), cookie: response.headers.get("set-cookie"), html: await response.text() };
};
const form = (fields: Record<string, string>, headers: Record<string, string> = {}): RequestInit => ({
  method: "POST",
  body: new URLSearchParams(fields).toString(),
  headers: { "content-type": "application/x-www-form-urlencoded", ...headers },
});

it("signs in with the API token and refuses everything else", async () => {
  expect(await page("/", {}, "")).toMatchObject({ status: 303, location: "/login" });
  expect(await page("/sources", {}, "subscriptions_token=wrong")).toMatchObject({ status: 303, location: "/login" });
  expect(await page("/login", form({ token: "wrong" }), "")).toMatchObject({ status: 303, location: "/login?failed=1" });

  const signedIn = await page("/login", form({ token: TOKEN }), "");
  expect(signedIn).toMatchObject({ status: 303, location: "/" });
  expect(signedIn.cookie).toContain("HttpOnly");
  expect(signedIn.cookie).toContain("SameSite=Strict");

  // A form posted from another site is refused even with a valid cookie.
  expect((await page("/sources/x/poll", form({}, { origin: "https://evil.example" }))).status).toBe(403);
});

it("shows a subscription's pipeline, its runs step by step, and what was delivered", async () => {
  network({ "https://hooks.example.com/": () => new Response("ok") });
  await call("POST", "/v1/subscriptions", { name: "inspected", plan: pipe(Plan.from(Source.custom({ name: "inspect" })), Plan.filter(Where.field("text").contains("keep"), "keeps")) });
  await call("POST", "/v1/subscriptions/inspected/destinations", Destination.webhook("https://hooks.example.com/x"));

  // Before anything has run, the pipeline still shows the steps the plan declares.
  const empty = await page("/subscriptions/inspected");
  expect(empty.status).toBe(200);
  expect(empty.html).toContain("keeps");
  expect(empty.html).toContain("Nothing emitted yet.");
  expect(empty.html).toContain("nothing has reached it");

  await call("POST", "/v1/push/inspect", { body: "keep this <script>alert(1)</script>" });
  await call("POST", "/v1/push/inspect", { body: "drop this" });
  const runs = await eventually(async () => {
    const all = (await call("GET", "/v1/subscriptions/inspected/runs")).body.runs;
    expect(all.filter((r: any) => r.status !== "running")).toHaveLength(2);
    return all as Array<any>;
  });

  const overview = await page("/");
  expect(overview.html).toContain('href="/subscriptions/inspected"');

  const subscription = await page("/subscriptions/inspected");
  expect(subscription.html).toContain("<b>2</b> of 2 passed");
  expect(subscription.html).toContain("<b>1</b> of 2 passed");
  expect(subscription.html).toContain("hooks.example.com");

  const emitted = runs.find((r) => r.status === "emitted");
  const run = await page(`/runs/${emitted.id}`);
  expect(run.html).toContain("This run emitted an event");
  // Observed content is shown as text, never as markup.
  expect(run.html).toContain("&lt;script&gt;alert(1)&lt;/script&gt;");
  expect(run.html).not.toContain("<script>alert(1)</script>");

  const filtered = await page(`/runs/${runs.find((r) => r.status === "filtered").id}`);
  expect(filtered.html).toContain("This run had nothing to emit");
  expect(filtered.html).toContain("condition not met");

  // Label from the run page, then replay from the subscription page.
  expect((await page(`/runs/${emitted.id}/label`, form({ relevant: "1" }))).status).toBe(303);
  const started = await page("/subscriptions/inspected/replay", form({ version: "1", from: "", to: "" }));
  expect(started.location).toMatch(/^\/replays\/rpl_/);
  await eventually(async () => expect((await page(started.location!)).html).toContain("Precision"));

  const event = (await call("GET", "/v1/subscriptions/inspected/events")).body.events[0];
  const detail = await page(`/events/${event.id}`);
  expect(detail.html).toContain("Evidence");
  expect(detail.html).toContain("delivered");

  for (const path of ["/sources", "/deliveries", "/deliveries?status=dead"]) expect((await page(path)).status, path).toBe(200);
  const source = (await call("GET", "/v1/sources")).body.sources[0];
  expect((await page(`/sources/${source.id}`)).html).toContain("/v1/push/inspect");
  expect((await page("/subscriptions/nope")).status).toBe(404);
});
