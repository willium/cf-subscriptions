import { env, exports } from "cloudflare:workers";
import { vi } from "vitest";

export const TOKEN = "test-token";

/** Calls the Worker's own API, as a client would. */
export async function call<T = any>(method: string, path: string, body?: unknown, headers: Record<string, string> = {}): Promise<{ status: number; body: T }> {
  const response = await exports.default.fetch(
    new Request(`https://subscriptions.test${path}`, {
      method,
      headers: { authorization: `Bearer ${TOKEN}`, ...(body === undefined ? {} : { "content-type": "application/json" }), ...headers },
      body: body === undefined ? undefined : typeof body === "string" ? body : JSON.stringify(body),
    }),
  );
  const text = await response.text();
  let parsed: unknown = text;
  try {
    parsed = JSON.parse(text);
  } catch {
    // Not JSON; leave as text.
  }
  return { status: response.status, body: parsed as T };
}

export interface Received {
  readonly url: string;
  readonly headers: Headers;
  readonly body: string;
}

/**
 * Replaces the network. Routes are matched by URL prefix; anything unmatched fails the test loudly.
 * Returns everything that was requested, so tests can count fetches and inspect deliveries.
 */
export function network(routes: Record<string, (request: Request, body: string) => Response | Promise<Response>>): { requests: Array<Received>; to(prefix: string): Array<Received> } {
  const requests: Array<Received> = [];
  vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
    const request = new Request(input as RequestInfo, init as RequestInit);
    const body = request.method === "GET" ? "" : await request.text();
    requests.push({ url: request.url, headers: request.headers, body });
    const route = Object.keys(routes).find((prefix) => request.url.startsWith(prefix));
    if (!route) throw new Error(`Unexpected request to ${request.url}`);
    return routes[route]!(request, body);
  });
  return { requests, to: (prefix) => requests.filter((r) => r.url.startsWith(prefix)) };
}

export function rss(items: ReadonlyArray<{ id: string; title: string; body?: string }>): Response {
  const xml = `<?xml version="1.0"?><rss version="2.0"><channel><title>Feed</title>${items
    .map((i) => `<item><guid>${i.id}</guid><title>${i.title}</title><link>https://news.example.com/${i.id}</link><description>${i.body ?? i.title}</description></item>`)
    .join("")}</channel></rss>`;
  return new Response(xml, { headers: { "content-type": "application/rss+xml" } });
}

export async function eventually<T>(check: () => Promise<T> | T, timeout = 10_000): Promise<T> {
  return vi.waitFor(check, { timeout, interval: 50 });
}

export { env };
