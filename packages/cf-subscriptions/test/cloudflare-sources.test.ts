import { Schema } from "effect";
import { describe, expect, it } from "vitest";
import { Plan, Source } from "../src/index";
import type { SubscriptionsEnv } from "../src/runtime/env";
import { poll, scriptSource } from "../src/runtime/poll";
import { validatePlan } from "../src/sdk/plan";
import { declarations, functionSource } from "../src/sdk/source";

/** A fake of the two Cloudflare APIs these sources call, recording what they were asked. */
function cloudflare(answers: { search?: unknown; json?: unknown; script?: unknown; status?: number }) {
  const calls: Array<{ api: string; args: Array<unknown> }> = [];
  const reply = (body: unknown) => Response.json(body, { status: answers.status ?? 200 });
  const env = {
    AI: {
      websearch: async (request: unknown) => {
        calls.push({ api: "websearch", args: [request] });
        return reply(answers.search);
      },
    },
    BROWSER: {
      quickAction: async (action: string, options: unknown) => {
        calls.push({ api: `quickAction:${action}`, args: [options] });
        return reply({ success: true, result: answers.json });
      },
      script: async (code: string, options: unknown) => {
        calls.push({ api: "script", args: [code, options] });
        return reply({ success: true, result: answers.script });
      },
    },
    SUBSCRIPTIONS_AI_GATEWAY: "subscriptions",
    PORTAL_PASSWORD: "hunter2",
    SUBSCRIPTIONS_SIGNING_SECRET: "root",
  } as unknown as SubscriptionsEnv;
  return { env, calls };
}

const configOf = (source: unknown) => declarations(source)[0]!.spec.config as Record<string, unknown>;

describe("Source.search", () => {
  it("declares a query, checked hourly by default", () => {
    const [decl] = declarations(Source.search({ query: "  durable objects outage ", provider: "exa", limit: 50 }));
    expect(decl!.spec).toEqual({ type: "search", config: { query: "durable objects outage", provider: "exa", limit: 10 } });
    expect(decl!.everyMs).toBe(3_600_000);
  });

  it("turns each result into an item keyed by its URL, through the configured gateway", async () => {
    const { env, calls } = cloudflare({
      search: {
        items: [
          { url: "https://news.example.com/a#top", title: "A", description: "first" },
          { url: "http://localhost/internal", title: "Not public" },
          { title: "No URL" },
          { url: "https://news.example.com/b", title: "B", lastModifiedDate: "2026-11-28T00:00:00Z" },
        ],
        metadata: { query: "q", requestId: "r", latencyMs: 1 },
      },
    });
    const outcome = await poll(env, "search", configOf(Source.search({ query: "acme launch", provider: "linkup" })), {});
    expect(calls).toEqual([{ api: "websearch", args: [{ gatewayId: "subscriptions", query: "acme launch", limit: undefined, provider: "linkup" }] }]);
    if (outcome.kind !== "items") throw new Error("expected items");
    expect(outcome.candidates.map((c) => c.itemKey)).toEqual(["https://news.example.com/a", "https://news.example.com/b"]);
    expect(JSON.parse(outcome.candidates[1]!.body)).toMatchObject({ title: "B", query: "acme launch", rank: 3 });
    expect(outcome.candidates[1]!.publishedAt).toBe("2026-11-28T00:00:00Z");
  });

  it("does not count a reworded snippet as a new result", async () => {
    const first = cloudflare({ search: { items: [{ url: "https://x.example.com/", description: "one wording" }] } });
    const second = cloudflare({ search: { items: [{ url: "https://x.example.com/", description: "another wording" }] } });
    const config = configOf(Source.search({ query: "x" }));
    const [a, b] = await Promise.all([poll(first.env, "search", config, {}), poll(second.env, "search", config, {})]);
    if (a.kind !== "items" || b.kind !== "items") throw new Error("expected items");
    expect(a.candidates[0]!.fingerprint).toBe(b.candidates[0]!.fingerprint);
  });

  it("reports a provider error as a failed poll", async () => {
    const { env } = cloudflare({ search: { success: false, errors: [{ message: "web_search_payment_required" }] }, status: 402 });
    await expect(poll(env, "search", configOf(Source.search({ query: "x" })), {})).rejects.toThrow(/402: web_search_payment_required/);
  });
});

describe("Source.browser with extract", () => {
  const Release = Schema.Struct({ version: Schema.String, date: Schema.String, summary: Schema.String });

  it("sends the prompt and an Effect Schema as JSON Schema to the json Quick Action", async () => {
    const { env, calls } = cloudflare({
      json: { releases: [{ version: "2.4.0", date: "2026-11-20", summary: "Adds EU region" }, { version: "2.3.1", date: "2026-11-02", summary: "Fixes" }] },
    });
    const source = Source.browser({
      url: "https://acme.example.com/changelog",
      extract: { prompt: "List every release on this page", schema: Schema.Struct({ releases: Schema.Array(Release) }) },
      items: "releases",
      key: "version",
      compare: ["version", "date"],
    });
    const outcome = await poll(env, "browser", configOf(source), {});
    const options = calls[0]!.args[0] as { url: string; prompt: string; response_format: { type: string; json_schema: { type: string } } };
    expect(calls[0]!.api).toBe("quickAction:json");
    expect(options.url).toBe("https://acme.example.com/changelog");
    expect(options.response_format.type).toBe("json_schema");
    expect(options.response_format.json_schema.type).toBe("object");
    if (outcome.kind !== "items") throw new Error("expected items");
    expect(outcome.candidates.map((c) => c.itemKey)).toEqual(["2.4.0", "2.3.1"]);
  });

  it("ignores drift outside the compared fields", async () => {
    const config = configOf(
      Source.browser({ url: "https://acme.example.com/changelog", extract: { prompt: "releases" }, items: "releases", key: "version", compare: ["version"] }),
    );
    const read = (summary: string) => poll(cloudflare({ json: { releases: [{ version: "1", summary }] } }).env, "browser", config, {});
    const [a, b] = await Promise.all([read("Adds a region"), read("Introduces a new region")]);
    if (a.kind !== "items" || b.kind !== "items") throw new Error("expected items");
    expect(a.candidates[0]!.fingerprint).toBe(b.candidates[0]!.fingerprint);
  });
});

describe("Source.browser with a script", () => {
  it("sends the function's source to Browser Run with Puppeteer, and its result becomes the document", async () => {
    const { env, calls } = cloudflare({ script: { plan: "Team", monthly: 49, currency: "EUR" } });
    const source = Source.browser({
      url: "https://acme.example.com/pricing",
      script: async ({ page, url, secrets }) => {
        await page.goto(url);
        return { password: secrets.PORTAL_PASSWORD };
      },
      secrets: ["PORTAL_PASSWORD"],
      timeout: "90 seconds",
    });
    const config = configOf(source);
    expect(config.timeoutMs).toBe(90_000);
    const outcome = await poll(env, "browser", config, {});
    const [code, options] = calls[0]!.args as [string, unknown];
    expect(calls[0]!.api).toBe("script");
    expect(options).toEqual({ library: "puppeteer", timeout: 90_000 });
    expect(code).toContain("await page.goto(url)");
    expect(code).toContain('"PORTAL_PASSWORD":"hunter2"');
    expect(code).toContain('url: "https://acme.example.com/pricing"');
    if (outcome.kind !== "document") throw new Error("expected a document");
    expect(JSON.parse(outcome.candidate.body)).toEqual({ currency: "EUR", monthly: 49, plan: "Team" });
  });

  it("never hands Subscriptions' own secrets to a script", async () => {
    const { env, calls } = cloudflare({ script: {} });
    const config = configOf(Source.browser({ script: "async () => ({})", secrets: ["SUBSCRIPTIONS_SIGNING_SECRET"] }));
    await expect(poll(env, "browser", config, {})).rejects.toThrow(/belongs to Subscriptions/);
    expect(calls).toEqual([]);
  });

  it("wraps the script so Wrangler's __name helper exists in the browser", () => {
    const code = scriptSource("async ({ page }) => page.title()", { url: undefined, secrets: {} });
    expect(code).toMatch(/^async \(browserRun\) => \{\n  const __name = /);
    expect(code).toContain("url: null");
  });

  it("accepts arrow functions, function expressions and method shorthand", () => {
    expect(functionSource("async ({ page }) => 1")).toBe("async ({ page }) => 1");
    expect(functionSource("async function read({ page }) { return 1 }")).toBe("async function read({ page }) { return 1 }");
    expect(functionSource("async read({ page }) { return 1 }")).toBe("async function ({ page }) { return 1 }");
    expect(() => functionSource("return 1")).toThrow(/must be a function/);
  });
});

describe("plans", () => {
  it("carry search and browser sources as data, script included", () => {
    const plan = validatePlan(
      JSON.parse(
        JSON.stringify(
          Plan.from(
            Source.search({ query: "acme pricing change" }),
            Source.browser({ url: "https://acme.example.com/pricing", script: "async ({ page, url }) => { await page.goto(url); return page.title(); }" }),
          ),
        ),
      ),
    );
    expect(plan.sources.map((s) => s.spec.type)).toEqual(["search", "browser"]);
  });

  it("reject a browser source with neither extract nor script, or a private url", () => {
    const browser = (config: Record<string, unknown>) => ({ sources: [{ spec: { type: "browser", config } }], steps: [] });
    expect(() => validatePlan(browser({ url: "https://acme.example.com/" }))).toThrow(/either extract or script/);
    expect(() => validatePlan(browser({ url: "http://169.254.169.254/", script: "async () => 1" }))).toThrow();
    expect(() => validatePlan({ sources: [{ spec: { type: "search", config: { query: " " } } }], steps: [] })).toThrow(/needs a query/);
  });
});
