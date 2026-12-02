import { assertPublicUrl } from "../core/ssrf";
import type { SourceType } from "../core/types";
import { canonical, getPath, sha256 } from "../core/util";
import { binding, type BrowserBinding, type SubscriptionsEnv, type WebSearchBinding } from "./env";
import { MAX_BODY_CHARS } from "./observations";
import { FEED_ENTRY, htmlToText, parseFeed, SEARCH_RESULT } from "./parse";

/**
 * Acquisition for polled sources. Each adapter answers one question: what is at the source right
 * now? Deciding what is new is the Durable Object's job, because it holds the cursor.
 */

export interface HttpCursor {
  etag?: string;
  lastModified?: string;
}

export interface Candidate {
  /** Identifies the item within the source. A whole-document source has a single key. */
  readonly itemKey: string;
  /** What "changed" means for this item. Not always a hash of the body: see pages below. */
  readonly fingerprint: string;
  readonly contentType: string;
  readonly body: string;
  readonly url?: string;
  readonly publishedAt?: string;
  readonly metadata?: Record<string, unknown>;
}

export type PollOutcome =
  | { readonly kind: "unchanged"; readonly cursor: HttpCursor }
  /** A source that is one document: a page, or an API response taken whole. */
  | { readonly kind: "document"; readonly candidate: Candidate; readonly cursor: HttpCursor }
  /** A source that is a list of items: a feed, or an API response with an item path. */
  | { readonly kind: "items"; readonly candidates: ReadonlyArray<Candidate>; readonly cursor: HttpCursor };

/** The upstream asked us to slow down, or failed. Carries how long to wait when it said. */
export class PollError extends Error {
  constructor(
    message: string,
    readonly retryAfterMs?: number,
  ) {
    super(message);
  }
}

export const USER_AGENT = "cf-subscriptions/0.1 (+https://developers.cloudflare.com/workers/)";
const TIMEOUT_MS = 20_000;

export async function poll(
  env: SubscriptionsEnv,
  type: SourceType,
  config: Record<string, unknown>,
  cursor: HttpCursor,
  fetcher: typeof fetch = fetch,
): Promise<PollOutcome> {
  if (type === "search") return pollSearch(env, config);
  if (type === "browser") return pollBrowser(env, config);

  const url = assertPublicUrl(String(config.url));

  if (type === "web" && config.render) {
    const html = await browserResult(browser(env), "content", { url: url.toString() });
    if (typeof html !== "string") throw new PollError(`Browser Run returned no HTML for ${url.host}`);
    return { kind: "document", candidate: await pageCandidate(url, html), cursor: {} };
  }

  const headers = new Headers({ "user-agent": USER_AGENT });
  for (const [name, value] of Object.entries((config.headers as Record<string, string | { secret: string }>) ?? {})) {
    headers.set(name, typeof value === "string" ? value : secret(env, value.secret));
  }
  if (cursor.etag) headers.set("if-none-match", cursor.etag);
  if (cursor.lastModified) headers.set("if-modified-since", cursor.lastModified);

  const post = type === "api" && config.method === "POST";
  if (post && config.body !== undefined) headers.set("content-type", "application/json");
  if (type === "api") headers.set("accept", "application/json");

  const response = await fetcher(url, {
    method: post ? "POST" : "GET",
    headers,
    body: post && config.body !== undefined ? JSON.stringify(config.body) : undefined,
    redirect: "follow",
    signal: AbortSignal.timeout(TIMEOUT_MS),
  });

  if (response.status === 304) return { kind: "unchanged", cursor };
  if (response.status === 429 || response.status === 503) {
    throw new PollError(`${url.host} answered ${response.status}`, retryAfterMs(response.headers.get("retry-after")));
  }
  if (!response.ok) throw new PollError(`${url.host} answered ${response.status}`);

  const next: HttpCursor = {
    etag: response.headers.get("etag") ?? undefined,
    lastModified: response.headers.get("last-modified") ?? undefined,
  };
  const body = await readText(response, MAX_BODY_CHARS);
  const contentType = response.headers.get("content-type") ?? "application/octet-stream";

  if (type === "rss") {
    const candidates = await Promise.all(
      parseFeed(body).map(async ({ key, entry }) => {
        const json = JSON.stringify(entry);
        return {
          itemKey: key,
          fingerprint: await sha256(json),
          contentType: FEED_ENTRY,
          body: json,
          url: entry.link,
          publishedAt: entry.published,
          metadata: { title: entry.title, author: entry.author, feed: url.toString() },
        } satisfies Candidate;
      }),
    );
    return { kind: "items", candidates, cursor: next };
  }

  if (type === "api") return jsonOutcome(parseJson(body, url), config, url.toString(), url.host, next);

  if (/html/i.test(contentType)) return { kind: "document", candidate: await pageCandidate(url, body), cursor: next };
  return {
    kind: "document",
    candidate: { itemKey: url.toString(), fingerprint: await sha256(body), contentType, body, url: url.toString() },
    cursor: next,
  };
}

/**
 * Turns a JSON value into what a source found: one item per element when `items` names an array,
 * otherwise the whole value as one document. `compare` narrows what counts as a change to an item,
 * for producers whose other fields drift between reads, such as a model extracting from a page.
 */
async function jsonOutcome(json: unknown, config: Record<string, unknown>, url: string, from: string, cursor: HttpCursor): Promise<PollOutcome> {
  const compare = Array.isArray(config.compare) ? (config.compare as ReadonlyArray<string>) : undefined;
  const fingerprintOf = (value: unknown) =>
    sha256(canonical(compare ? Object.fromEntries(compare.map((path) => [path, getPath(value, path) ?? null])) : value));

  if (typeof config.items === "string") {
    const items = config.items === "" ? json : getPath(json, config.items);
    if (!Array.isArray(items)) throw new PollError(`"${config.items}" is not an array in what ${from} returned`);
    const candidates = await Promise.all(
      items.map(async (item) => {
        const text = canonical(item);
        const fingerprint = await fingerprintOf(item);
        const key = typeof config.key === "string" ? getPath(item, config.key) : undefined;
        return {
          itemKey: key === undefined || key === null ? fingerprint : String(key),
          fingerprint,
          contentType: "application/json",
          body: text,
          url,
        } satisfies Candidate;
      }),
    );
    return { kind: "items", candidates, cursor };
  }
  const text = canonical(json);
  return {
    kind: "document",
    candidate: { itemKey: url, fingerprint: await fingerprintOf(json), contentType: "application/json", body: text, url },
    cursor,
  };
}

/**
 * A search source: a query put to Cloudflare's Web Search API on a schedule. Each result is an
 * item keyed by its URL, and only the URL counts: a provider rewording a snippet is not news,
 * a page that was not in the results before is.
 */
async function pollSearch(env: SubscriptionsEnv, config: Record<string, unknown>): Promise<PollOutcome> {
  const ai = env.AI as unknown as Partial<WebSearchBinding> | undefined;
  if (typeof ai?.websearch !== "function") {
    throw new PollError("A search source needs the AI binding, on a runtime with Web Search (workerd 1.20260924.1 or later)");
  }
  const query = String(config.query);
  const response = await ai.websearch({
    gatewayId: typeof config.gateway === "string" ? config.gateway : (env.SUBSCRIPTIONS_AI_GATEWAY ?? "default"),
    query,
    limit: typeof config.limit === "number" ? config.limit : undefined,
    provider: typeof config.provider === "string" ? config.provider : undefined,
  });
  const body = (await readJson(response, "Web Search")) as { items?: ReadonlyArray<Record<string, unknown>> };

  const candidates: Array<Candidate> = [];
  for (const [rank, item] of (body.items ?? []).entries()) {
    if (typeof item.url !== "string") continue;
    let url: string;
    try {
      const parsed = assertPublicUrl(item.url);
      parsed.hash = "";
      url = parsed.toString();
    } catch {
      continue;
    }
    const result = { ...item, url, query, rank };
    candidates.push({
      itemKey: url,
      fingerprint: await sha256(url),
      contentType: SEARCH_RESULT,
      body: JSON.stringify(result),
      url,
      publishedAt: typeof item.lastModifiedDate === "string" ? item.lastModifiedDate : undefined,
      metadata: { title: item.title, query, rank, provider: config.provider },
    });
  }
  return { kind: "items", candidates, cursor: {} };
}

/**
 * A browser source: Browser Run turning something without an API into one. Either a Quick Action
 * extracts JSON from a page with a prompt and a schema, or a Puppeteer function drives the page
 * (logs in, picks options, clicks through) and returns JSON. The function runs in Cloudflare's
 * browser through `script()`, not in this Worker; it arrives as source text, so a plan can carry it.
 */
async function pollBrowser(env: SubscriptionsEnv, config: Record<string, unknown>): Promise<PollOutcome> {
  const target = typeof config.url === "string" ? assertPublicUrl(config.url).toString() : undefined;
  const label = target ? new URL(target).host : "a browser script";

  if (typeof config.script === "string") {
    const secrets = Object.fromEntries(((config.secrets as ReadonlyArray<string> | undefined) ?? []).map((name) => [name, secret(env, name)]));
    const result = await browserScript(browser(env), scriptSource(config.script, { url: target, secrets }), Number(config.timeoutMs) || undefined);
    return jsonOutcome(result, config, target ?? `script:${await sha256(config.script)}`, label, {});
  }

  const extract = config.extract as { prompt?: string; schema?: Record<string, unknown> } | undefined;
  if (!target || !extract) throw new PollError("A browser source needs a url and extract, or a script");
  const result = await browserResult(browser(env), "json", {
    url: target,
    prompt: extract.prompt,
    response_format: extract.schema ? { type: "json_schema", json_schema: extract.schema } : undefined,
  });
  return jsonOutcome(result, config, target, label, {});
}

/**
 * The source of the async function `script()` runs. The subscription's own function is wrapped so it is
 * also handed the source's url and the secrets it named. `__name` is defined because Wrangler's
 * bundler inserts calls to it into named functions, and the browser has no such global.
 */
export function scriptSource(code: string, context: { url?: string; secrets: Record<string, string> }): string {
  return `async (browserRun) => {
  const __name = (target) => target;
  const run = (${code});
  return run({ ...browserRun, url: ${JSON.stringify(context.url ?? null)}, secrets: ${JSON.stringify(context.secrets)} });
}`;
}

function browser(env: SubscriptionsEnv): BrowserBinding {
  if (!env.BROWSER) throw new PollError("This source needs Browser Run, and no BROWSER binding is configured");
  return env.BROWSER;
}

/**
 * Reads a secret a source named. Subscriptions' own secrets are never handed out: a plan is data
 * anyone with the API token can write, and a browser script could send what it is given anywhere.
 */
export function secret(env: SubscriptionsEnv, name: string): string {
  if (name.startsWith("SUBSCRIPTIONS_")) throw new PollError(`Secret "${name}" belongs to Subscriptions and cannot be given to a source`);
  const value = binding<string>(env, name);
  if (typeof value !== "string") throw new PollError(`Secret "${name}" is not set on this Worker`);
  return value;
}

async function browserResult(run: BrowserBinding, action: "content" | "json", options: Record<string, unknown>): Promise<unknown> {
  const body = (await readJson(await run.quickAction(action, options), `Browser Run ${action}`)) as { result?: unknown };
  return body.result;
}

async function browserScript(run: BrowserBinding, code: string, timeout?: number): Promise<unknown> {
  const body = (await readJson(await run.script(code, { library: "puppeteer", timeout }), "Browser Run script")) as { result?: unknown };
  return body.result ?? null;
}

/** Reads a Cloudflare JSON response, turning `{ success: false, errors }` and rate limits into a PollError. */
async function readJson(response: Response, what: string): Promise<unknown> {
  if (response.status === 429 || response.status === 503) {
    throw new PollError(`${what} answered ${response.status}`, retryAfterMs(response.headers.get("retry-after")));
  }
  const text = await readText(response, MAX_BODY_CHARS);
  let body: { success?: boolean; errors?: ReadonlyArray<{ message?: string }> } | undefined;
  try {
    body = JSON.parse(text);
  } catch {
    throw new PollError(`${what} answered ${response.status} without JSON`);
  }
  if (!response.ok || body?.success === false) {
    const reason = body?.errors?.map((e) => e.message).filter(Boolean).join("; ");
    throw new PollError(`${what} answered ${response.status}${reason ? `: ${reason}` : ""}`);
  }
  return body;
}

/**
 * A page counts as changed when its readable text changes. Hashing the markup instead would
 * report a change on every fetch of any page that embeds a nonce, a timestamp or a rotating ad.
 */
async function pageCandidate(url: URL, html: string): Promise<Candidate> {
  const page = await htmlToText(html);
  return {
    itemKey: url.toString(),
    fingerprint: await sha256(page.text),
    contentType: "text/html",
    body: html,
    url: url.toString(),
    metadata: { title: page.title },
  };
}

function parseJson(body: string, url: URL): unknown {
  try {
    return JSON.parse(body);
  } catch {
    throw new PollError(`${url.host} did not return JSON`);
  }
}

function retryAfterMs(header: string | null): number | undefined {
  if (!header) return undefined;
  const seconds = Number(header);
  if (Number.isFinite(seconds)) return Math.max(0, seconds * 1000);
  const date = Date.parse(header);
  return Number.isNaN(date) ? undefined : Math.max(0, date - Date.now());
}

/** Reads a response as text, stopping at a limit so an unbounded body cannot exhaust memory. */
async function readText(response: Response, limit: number): Promise<string> {
  if (!response.body) return "";
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let out = "";
  while (out.length < limit) {
    const { value, done } = await reader.read();
    if (done) break;
    out += value;
  }
  await reader.cancel().catch(() => undefined);
  return out.length > limit ? out.slice(0, limit) : out;
}
