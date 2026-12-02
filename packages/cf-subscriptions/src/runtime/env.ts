import type { SourceObject } from "./source-object";
import type { SubscriptionObject } from "./subscription-object";

/**
 * The bindings Subscriptions expects. Names are conventions; see examples/security/wrangler.jsonc.
 * Optional bindings switch features on: without `AI` there are no model steps and no search
 * sources, without `BROWSER` no rendered pages or browser sources, without `VECTORS` no semantic
 * deduplication.
 */
export interface SubscriptionsEnv {
  /** Configuration, relationships, run and delivery records. */
  readonly DB: D1Database;
  /** Raw observation content. */
  readonly BLOBS: R2Bucket;
  /** Observations waiting to be processed. */
  readonly PROCESS_QUEUE: Queue;
  /** Deliveries waiting for another attempt. */
  readonly DELIVERY_QUEUE: Queue;
  /** One poller per distinct source. */
  readonly SOURCE: DurableObjectNamespace<SourceObject>;
  /** Per-subscription live fan-out and durable step state. */
  readonly SUBSCRIPTION: DurableObjectNamespace<SubscriptionObject>;

  readonly AI?: Ai;
  readonly BROWSER?: BrowserBinding;
  readonly VECTORS?: VectorizeIndex;
  readonly REPLAY?: Workflow;
  readonly METRICS?: AnalyticsEngineDataset;
  readonly CF_VERSION_METADATA?: { readonly id: string };

  /** Bearer token for the management API and dashboard. */
  readonly SUBSCRIPTIONS_API_TOKEN?: string;
  /** Root secret that outbound webhook signing keys are derived from. */
  readonly SUBSCRIPTIONS_SIGNING_SECRET?: string;
  /** Workers AI gateway to route model calls through, if any. */
  readonly SUBSCRIPTIONS_AI_GATEWAY?: string;
}

/**
 * The part of the Browser Run binding Subscriptions uses: Quick Actions for rendering and AI extraction,
 * and `script` for a Puppeteer function that runs in Cloudflare's browser, not in this Worker.
 * Both answer with a Response, whose JSON body is `{ success, result }` or `{ success: false, errors }`.
 */
export interface BrowserBinding {
  quickAction(action: "content" | "json", options: Record<string, unknown>): Promise<Response>;
  script(code: string, options?: { library?: "puppeteer" | "playwright"; timeout?: number }): Promise<Response>;
}

/** The Web Search API, reached through the AI binding (workerd 1.20260924.1 or later). */
export interface WebSearchBinding {
  websearch(request: { gatewayId: string; query: string; limit?: number; provider?: string }): Promise<Response>;
}

/** Reads a binding or secret the library does not know by name: destinations and `{ secret }` references. */
export function binding<T = unknown>(env: SubscriptionsEnv, name: string): T | undefined {
  return (env as unknown as Record<string, T | undefined>)[name];
}

export function log(level: "info" | "warn" | "error", message: string, fields: Record<string, unknown> = {}): void {
  const line = JSON.stringify({ message, ...fields });
  if (level === "error") console.error(line);
  else if (level === "warn") console.warn(line);
  else console.log(line);
}
