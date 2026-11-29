import { assertPublicUrl } from "../core/ssrf";
import type { SourceType } from "../core/types";
import { canonical, getPath, sha256 } from "../core/util";
import { binding, type WatchesEnv } from "./env";
import { MAX_BODY_CHARS } from "./observations";
import { FEED_ENTRY, htmlToText, parseFeed } from "./parse";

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

const USER_AGENT = "cf-watches/0.1 (+https://developers.cloudflare.com/workers/)";
const TIMEOUT_MS = 20_000;

export async function poll(
  env: WatchesEnv,
  type: SourceType,
  config: Record<string, unknown>,
  cursor: HttpCursor,
  fetcher: typeof fetch = fetch,
): Promise<PollOutcome> {
  const url = assertPublicUrl(String(config.url));

  if (type === "web" && config.render) {
    if (!env.BROWSER) throw new PollError("This source needs a rendered page, and no BROWSER binding is configured");
    const rendered = await env.BROWSER.quickAction("content", { url: url.toString() });
    const html = typeof rendered === "string" ? rendered : await rendered.text();
    return { kind: "document", candidate: await pageCandidate(url, html), cursor: {} };
  }

  const headers = new Headers({ "user-agent": USER_AGENT });
  for (const [name, value] of Object.entries((config.headers as Record<string, string | { secret: string }>) ?? {})) {
    const resolved = typeof value === "string" ? value : binding<string>(env, value.secret);
    if (resolved === undefined) throw new PollError(`Secret "${(value as { secret: string }).secret}" is not set on this Worker`);
    headers.set(name, resolved);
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

  if (type === "api") {
    const json = parseJson(body, url);
    if (typeof config.items === "string") {
      const items = getPath(json, config.items);
      if (!Array.isArray(items)) throw new PollError(`"${config.items}" is not an array in the response from ${url.host}`);
      const candidates = await Promise.all(
        items.map(async (item) => {
          const text = canonical(item);
          const fingerprint = await sha256(text);
          const key = typeof config.key === "string" ? getPath(item, config.key) : undefined;
          return {
            itemKey: key === undefined || key === null ? fingerprint : String(key),
            fingerprint,
            contentType: "application/json",
            body: text,
            url: url.toString(),
          } satisfies Candidate;
        }),
      );
      return { kind: "items", candidates, cursor: next };
    }
    const text = canonical(json);
    return {
      kind: "document",
      candidate: { itemKey: url.toString(), fingerprint: await sha256(text), contentType: "application/json", body: text, url: url.toString() },
      cursor: next,
    };
  }

  if (/html/i.test(contentType)) return { kind: "document", candidate: await pageCandidate(url, body), cursor: next };
  return {
    kind: "document",
    candidate: { itemKey: url.toString(), fingerprint: await sha256(body), contentType, body, url: url.toString() },
    cursor: next,
  };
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
