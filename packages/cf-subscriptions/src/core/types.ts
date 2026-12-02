/**
 * The vocabulary of Subscriptions:
 *
 *   Sources → Observations → Subscriptions → Events → Destinations
 *
 * A Run is the record of one observation going through one subscription version.
 */

/**
 * The sources Subscriptions acquires itself are the ones Cloudflare can reach natively: pages, feeds
 * and APIs by polling, searches through the Web Search API, pages driven in Browser Run, mail by
 * Email Routing, webhooks by HTTP, and streams by holding a WebSocket open to them. Anything else
 * is a custom source, fed by whatever you run: there are no per-service API wrappers to maintain.
 */
export type SourceType = "web" | "rss" | "api" | "search" | "browser" | "websocket" | "email" | "webhook" | "custom";

/** Source types the platform polls on a schedule. */
export const POLLED: ReadonlySet<SourceType> = new Set(["web", "rss", "api", "search", "browser"]);

/** Source types the platform holds a connection open to, for as long as a subscription wants them. */
export const CONNECTED: ReadonlySet<SourceType> = new Set(["websocket"]);


/** Where information comes from. Everything in `config` is part of the source's identity. */
export interface SourceSpec {
  readonly type: SourceType;
  readonly config: Readonly<Record<string, unknown>>;
}

/** Which subset of a source a subscription wants. Belongs to the source–subscription relationship, not the source. */
export interface MatchConfig {
  /** Sender allow-list, checked against `metadata.from`. Case-insensitive. */
  readonly from?: ReadonlyArray<string>;
  readonly subject?: { readonly contains?: string };
  /** Keep observations whose text contains any of these. Case-insensitive. */
  readonly contains?: string | ReadonlyArray<string>;
  /** CSS selector. Only the matching part of a page is read, and only changes to it count. */
  readonly selector?: string;
  readonly where?: Predicate;
}

/** One source as consumed by one subscription. */
export interface SourceDecl {
  readonly spec: SourceSpec;
  readonly match?: MatchConfig;
  /** How often this subscription wants the source checked. The shared poller runs at the fastest cadence asked for. */
  readonly everyMs?: number;
  /** For feeds: how many existing items to emit the first time the source is seen. */
  readonly backfill?: number;
}

/** A deterministic condition over a value, expressed as data so it can live in a plan. */
export type Predicate =
  | { readonly all: ReadonlyArray<Predicate> }
  | { readonly any: ReadonlyArray<Predicate> }
  | { readonly not: Predicate }
  | {
      readonly path: string;
      readonly op: "eq" | "ne" | "gt" | "gte" | "lt" | "lte" | "contains" | "matches" | "in" | "exists";
      readonly value?: unknown;
    };

/** The common envelope every source produces. Content lives in R2; this is the reference to it. */
export interface ObservationEnvelope {
  readonly id: string;
  readonly sourceId: string;
  readonly observedAt: string;
  readonly publishedAt?: string;
  readonly contentType: string;
  readonly contentRef: string;
  readonly contentHash: string;
  readonly url?: string;
  /** The observation this one revises, when the source can tell. */
  readonly previousId?: string;
  readonly metadata: Readonly<Record<string, unknown>>;
}

/** An observation as a subscription sees it: the envelope plus its parsed content. */
export interface Observation<T = unknown> extends ObservationEnvelope {
  /** Plain-text rendering, used by models and text matching. */
  readonly text: string;
  /** Deterministically parsed content: a feed item, a JSON body, an email, a page. */
  readonly data: T;
}

export interface Decision {
  /** Not necessarily a calibrated probability. */
  readonly score: number;
  readonly label?: string;
  readonly reason?: string;
}

/** What a subscription emits. */
export interface SubscriptionEvent<A = unknown> {
  readonly id: string;
  readonly subscriptionId: string;
  readonly subscriptionVersion: number;
  readonly createdAt: string;
  readonly observationIds: ReadonlyArray<string>;
  readonly data: A;
  readonly decision?: Decision;
}

export type RunStatus =
  /** Claimed by a consumer and not yet finished. */
  | "running"
  /** At least one event came out. */
  | "emitted"
  /** A step legitimately decided there was nothing to emit. */
  | "filtered"
  /** A model returned something that did not validate. Not the same as a decision not to emit. */
  | "invalid"
  /** Something broke. Retried. */
  | "failed";

export interface StepTrace {
  readonly index: number;
  readonly kind: string;
  readonly label: string;
  readonly outcome: "passed" | "dropped" | "invalid" | "failed";
  readonly ms: number;
  readonly cached?: boolean;
  readonly tokens?: number;
  readonly detail?: unknown;
  readonly output?: unknown;
}

export type DestinationType = "webhook" | "mcp-webhook" | "queue" | "workflow" | "agent" | "service" | "handler";

export interface DestinationSpec {
  readonly type: DestinationType;
  readonly config: Readonly<Record<string, unknown>>;
}

export type DeliveryStatus = "pending" | "delivered" | "failed" | "dead";

/** Queue message bodies. One shape per queue, tagged so a single consumer can route them. */
export type QueueMessage =
  | { readonly t: "observe"; readonly observationId: string }
  | { readonly t: "deliver"; readonly deliveryId: string };
