import { Duration, Effect, Schedule, Schema, Stream } from "effect";
import type { MatchConfig, Observation, SourceDecl, SourceSpec } from "../core/types";
import { durationMs } from "../core/util";
import { SubscriptionRuntime } from "./runtime";

/**
 * Sources are both things at once: a declaration the platform can read, and an Effect Stream a
 * subscription can compose. The stream never polls anything itself. It asks the runtime for the
 * observations this source contributes to the current run.
 */
export const Declared: unique symbol = Symbol.for("cf-subscriptions/Source");

export interface SourceStream<T = unknown> extends Stream.Stream<Observation<T>, never, SubscriptionRuntime> {
  readonly [Declared]: ReadonlyArray<SourceDecl>;
}

/** A value read from the Worker's environment when the request is made, never stored in a plan. */
export interface SecretRef {
  readonly secret: string;
}

interface Polled {
  /** How often to check: "30 seconds", "5 minutes", or milliseconds. */
  readonly every?: string | number;
  /** The same thing as an Effect Schedule. Its first delay is used as the interval. */
  readonly schedule?: Schedule.Schedule<unknown>;
}

type OneOrMany = { readonly url: string; readonly urls?: never } | { readonly urls: ReadonlyArray<string>; readonly url?: never };

export type WebOptions = OneOrMany &
  Polled & {
    /** Render the page in a browser first. Costs far more than a plain fetch; off by default. */
    readonly render?: boolean;
    readonly headers?: Readonly<Record<string, string | SecretRef>>;
    readonly match?: Pick<MatchConfig, "selector" | "contains" | "where">;
  };

export type RssOptions = OneOrMany &
  Polled & {
    /** How many existing entries to emit when the feed is first seen. Default 0: only new entries. */
    readonly backfill?: number;
    readonly match?: Pick<MatchConfig, "contains" | "where">;
  };

export type ApiOptions = Polled & {
  readonly url: string;
  readonly method?: "GET" | "POST";
  readonly headers?: Readonly<Record<string, string | SecretRef>>;
  readonly body?: unknown;
  /** Path to an array in the response. Each element becomes an observation. */
  readonly items?: string;
  /** Path, within an item, to what identifies it. Defaults to a hash of the item. */
  readonly key?: string;
  readonly backfill?: number;
  readonly match?: Pick<MatchConfig, "contains" | "where">;
};

export type SearchOptions = ({ readonly query: string; readonly queries?: never } | { readonly queries: ReadonlyArray<string>; readonly query?: never }) &
  Polled & {
    /** Who answers the query, through Cloudflare's Web Search API. Default `ceramic`. */
    readonly provider?: "ceramic" | "exa" | "linkup";
    /** Results per check, 1 to 10. The API does not paginate. Default 10. */
    readonly limit?: number;
    /** AI Gateway the search is billed and logged through. Defaults to `SUBSCRIPTIONS_AI_GATEWAY`, then `default`. */
    readonly gateway?: string;
    /** How many of the first results to emit when the query is first run. Default 0: only results that appear later. */
    readonly backfill?: number;
    readonly match?: Pick<MatchConfig, "contains" | "where">;
  };

/**
 * What a browser script is given. `page` and `browser` are Puppeteer's, in Cloudflare's browser.
 * `page` is typed loosely here so this package does not depend on Puppeteer; annotate it with
 * `import type { Page } from "@cloudflare/puppeteer"` if you want the full types.
 */
export interface BrowserScriptContext {
  readonly page: any;
  readonly browser: any;
  /** The source's `url`, if it declared one. */
  readonly url: string | null;
  /** The Worker secrets the source named in `secrets`, read when the script runs. */
  readonly secrets: Readonly<Record<string, string>>;
}

/**
 * Runs in Browser Run, not in your Worker, so it cannot use anything from the module it is
 * written in: no imports, no variables from outside the function. Only its source text is sent.
 */
export type BrowserScript = (context: BrowserScriptContext) => Promise<unknown>;

export type BrowserOptions = Polled & {
  /** The page to read. Required with `extract`; with `script`, passed to the script as `url`. */
  readonly url?: string;
  /** Read the page with a Quick Action: a prompt, a schema, or both. Browser Run's model fills it in. */
  readonly extract?: { readonly prompt?: string; readonly schema?: Schema.Top | Record<string, unknown> };
  /** Drive the page with Puppeteer and return JSON. A function, or its source as a string. */
  readonly script?: BrowserScript | string;
  /** Names of Worker secrets the script needs, such as a password. Never stored in the plan. */
  readonly secrets?: ReadonlyArray<string>;
  /** Path to an array in what comes back. Each element becomes an item, as with `Source.api`. */
  readonly items?: string;
  /** Path, within an item, to what identifies it. */
  readonly key?: string;
  /**
   * Paths whose values decide whether an item (or the whole result) changed. Everything else is
   * carried along but ignored, which matters when a model's wording drifts between reads.
   */
  readonly compare?: ReadonlyArray<string>;
  /** How many existing items to emit when the source is first seen. Default 0. */
  readonly backfill?: number;
  /** Longest a script may run, up to two minutes. Default one minute. */
  readonly timeout?: string | number;
  readonly match?: Pick<MatchConfig, "contains" | "where">;
};

export interface WebSocketOptions {
  /** Where the stream is served: `wss://` or `https://`. Subscriptions connects to it; it does not connect to Subscriptions. */
  readonly url: string;
  /** Sent with the connection request, to authenticate. Use a `SecretRef` for anything secret. */
  readonly headers?: Readonly<Record<string, string | SecretRef>>;
  /** Path, within a JSON message, to what identifies it. Defaults to a hash of the message, so the same message twice is one observation. */
  readonly key?: string;
  readonly match?: Pick<MatchConfig, "contains" | "where">;
}

export interface EmailOptions {
  /** The address mail is routed to. */
  readonly inbox: string;
  readonly match?: Pick<MatchConfig, "from" | "subject" | "contains" | "where">;
}

export interface WebhookOptions {
  /** Requests arrive at `/in/webhook/<name>`. */
  readonly name: string;
  /** How to check that a request is genuine. The secret is read from the named environment variable. */
  readonly verify?: { readonly scheme: "github" | "standard-webhooks" | "token"; readonly secret: string };
  readonly match?: Pick<MatchConfig, "contains" | "where">;
}

export interface CustomOptions {
  /** The stream to read. Publishers write to `/v1/streams/<name>`. */
  readonly name: string;
  readonly match?: MatchConfig;
}

const DEFAULT_INTERVAL_MS = 5 * 60_000;
const MIN_INTERVAL_MS = 5_000;

function interval(options: Polled, fallback = DEFAULT_INTERVAL_MS): number {
  let ms = fallback;
  if (options.every !== undefined) ms = durationMs(options.every);
  else if (options.schedule) ms = firstDelay(options.schedule) ?? fallback;
  return Math.max(MIN_INTERVAL_MS, ms);
}

/** A Schedule is a function, not data, so its interval is found by stepping it once. */
function firstDelay(schedule: Schedule.Schedule<unknown>): number | undefined {
  try {
    const stepped = Effect.flatMap(Schedule.toStep(schedule), (next) => next(Date.now(), undefined));
    const [, delay] = Effect.runSync(stepped as Effect.Effect<[unknown, Duration.Duration]>);
    const ms = Duration.toMillis(delay);
    return Number.isFinite(ms) && ms > 0 ? ms : undefined;
  } catch {
    return undefined;
  }
}

/** A search costs a provider's list price, so it is checked hourly unless asked otherwise. */
const DEFAULT_SEARCH_INTERVAL_MS = 60 * 60_000;
/** A browser session is the most expensive way to look at anything. */
const DEFAULT_BROWSER_INTERVAL_MS = 30 * 60_000;

/**
 * A function's source as an expression `script()` can call. Method shorthand (`async run({ page }) {}`)
 * is not an expression on its own, so it is turned into a function expression.
 */
export function functionSource(script: BrowserScript | string): string {
  const source = (typeof script === "string" ? script : script.toString()).trim();
  if (/^(async\s+)?(function\b|\(|[A-Za-z_$][\w$]*\s*=>)/.test(source)) return source;
  const method = /^(async\s+)?[A-Za-z_$][\w$]*\s*\(/.exec(source);
  if (method) return `${method[1] ? "async " : ""}function ${source.slice(method[0].length - 1)}`;
  throw new Error("A browser script must be a function, or the source text of one");
}

function jsonSchemaOf(schema: Schema.Top | Record<string, unknown>): Record<string, unknown> {
  if (!("~effect/Schema/Schema" in schema)) return schema as Record<string, unknown>;
  const document = Schema.toJsonSchemaDocument(schema as Schema.Top);
  const definitions = document.definitions as Record<string, unknown>;
  return { ...(document.schema as Record<string, unknown>), ...(Object.keys(definitions).length ? { $defs: definitions } : {}) };
}

function urlsOf(options: OneOrMany): ReadonlyArray<string> {
  return options.urls ?? [options.url];
}

/** `https:` and `wss:` name the same place. One spelling, so two subscriptions to it share one connection. */
function streamUrl(input: string): string {
  const url = new URL(input);
  if (url.protocol === "https:") url.protocol = "wss:";
  else if (url.protocol === "http:") url.protocol = "ws:";
  else if (url.protocol !== "wss:" && url.protocol !== "ws:") throw new Error(`Source.websocket needs a wss:// or https:// url, not ${input}`);
  return canonicalUrl(url.toString());
}

function canonicalUrl(input: string): string {
  const url = new URL(input);
  url.hash = "";
  url.hostname = url.hostname.toLowerCase();
  return url.toString();
}

function stream<T>(decls: ReadonlyArray<SourceDecl>): SourceStream<T> {
  const observations = Stream.unwrap(
    Effect.gen(function* () {
      const runtime = yield* SubscriptionRuntime;
      return Stream.fromIterable(runtime.feed(decls) as ReadonlyArray<Observation<T>>);
    }),
  );
  return Object.assign(observations, { [Declared]: decls });
}

function spec(type: SourceSpec["type"], config: Record<string, unknown>): SourceSpec {
  return { type, config: Object.fromEntries(Object.entries(config).filter(([, v]) => v !== undefined)) };
}

/** The parsed content of each kind of observation. */
export interface Page {
  readonly html: string;
  readonly title?: string;
}
export interface FeedEntry {
  readonly title?: string;
  readonly link?: string;
  readonly id?: string;
  readonly published?: string;
  readonly author?: string;
  readonly summary?: string;
  readonly content?: string;
}
/** One result of a search source. Optional fields are present when the provider returns them. */
export interface SearchResult {
  readonly url: string;
  readonly title?: string;
  readonly description?: string;
  readonly lastModifiedDate?: string;
  /** The query that found it, and where it ranked when it first appeared. */
  readonly query: string;
  readonly rank: number;
}
export interface Email {
  readonly from: string;
  readonly to: ReadonlyArray<string>;
  readonly subject: string;
  readonly text: string;
  readonly html?: string;
  readonly messageId?: string;
  readonly date?: string;
}
export const Source = {
  /** A web page, fetched on a schedule. An observation is a change to the page. */
  web: (options: WebOptions): SourceStream<Page> =>
    stream(
      urlsOf(options).map((url) => ({
        spec: spec("web", { url: canonicalUrl(url), render: options.render || undefined, headers: options.headers }),
        match: options.match,
        everyMs: interval(options),
      })),
    ),

  /** An RSS or Atom feed. An observation is a new or revised entry. */
  rss: (options: RssOptions): SourceStream<FeedEntry> =>
    stream(
      urlsOf(options).map((url) => ({
        spec: spec("rss", { url: canonicalUrl(url) }),
        match: options.match,
        everyMs: interval(options),
        backfill: options.backfill,
      })),
    ),

  /** A JSON API, requested on a schedule. An observation is a new item, or a change to the response. */
  api: <T = unknown>(options: ApiOptions): SourceStream<T> =>
    stream([
      {
        spec: spec("api", {
          url: canonicalUrl(options.url),
          method: options.method === "POST" ? "POST" : undefined,
          headers: options.headers,
          body: options.body,
          items: options.items,
          key: options.key,
        }),
        match: options.match,
        everyMs: interval(options),
        backfill: options.backfill,
      },
    ]),

  /**
   * A query put to the web on a schedule, through Cloudflare's Web Search API. An observation is
   * a result that was not there before: a search becomes a subscription to what the web says next.
   */
  search: (options: SearchOptions): SourceStream<SearchResult> =>
    stream(
      (options.queries ?? [options.query]).map((query) => ({
        spec: spec("search", {
          query: query.trim(),
          provider: options.provider,
          limit: options.limit === undefined ? undefined : Math.min(10, Math.max(1, Math.floor(options.limit))),
          gateway: options.gateway,
        }),
        match: options.match,
        everyMs: interval(options, DEFAULT_SEARCH_INTERVAL_MS),
        backfill: options.backfill,
      })),
    ),

  /**
   * Something with no API and no feed, read through Browser Run. With `extract`, a Quick Action
   * reads the page into JSON; with `script`, a Puppeteer function logs in, clicks through and
   * returns JSON. Either way the result is treated like an API response: items by `key`, or one
   * document. An observation is a new item or a change.
   */
  browser: <T = unknown>(options: BrowserOptions): SourceStream<T> => {
    if (!options.extract === !options.script) throw new Error("Source.browser needs either extract or script");
    if (options.extract && !options.url) throw new Error("Source.browser with extract needs a url");
    if (options.extract && !options.extract.prompt && !options.extract.schema) throw new Error("extract needs a prompt, a schema, or both");
    return stream([
      {
        spec: spec("browser", {
          url: options.url === undefined ? undefined : canonicalUrl(options.url),
          extract: options.extract && {
            ...(options.extract.prompt ? { prompt: options.extract.prompt } : {}),
            ...(options.extract.schema ? { schema: jsonSchemaOf(options.extract.schema) } : {}),
          },
          script: options.script === undefined ? undefined : functionSource(options.script),
          secrets: options.secrets?.length ? [...options.secrets].sort() : undefined,
          items: options.items,
          key: options.key,
          compare: options.compare?.length ? [...options.compare] : undefined,
          timeoutMs: options.timeout === undefined ? undefined : Math.min(120_000, durationMs(options.timeout)),
        }),
        match: options.match,
        everyMs: interval(options, DEFAULT_BROWSER_INTERVAL_MS),
        backfill: options.backfill,
      },
    ]);
  },

  /**
   * A stream someone else serves over a WebSocket: a firehose, a market feed, a process on a
   * machine of yours behind a tunnel. Subscriptions connects when the first subscription wants
   * it, stays connected, reconnects if the connection is lost, and hangs up when the last
   * subscription leaves. An observation is a message. `T` is the shape of a JSON message.
   */
  websocket: <T = unknown>(options: WebSocketOptions): SourceStream<T> =>
    stream([{ spec: spec("websocket", { url: streamUrl(options.url), headers: options.headers, key: options.key }), match: options.match }]),

  /** Mail delivered to an address by Email Routing. An observation is a message. */
  email: (options: EmailOptions): SourceStream<Email> =>
    stream([{ spec: spec("email", { inbox: options.inbox.toLowerCase() }), match: options.match }]),

  /** HTTP requests sent to this Worker. An observation is a request. */
  webhook: <T = unknown>(options: WebhookOptions): SourceStream<T> =>
    stream([{ spec: spec("webhook", { name: options.name, verify: options.verify }), match: options.match }]),

  /**
   * A stream you feed yourself: a named log that a `Publisher` holds a socket to, or that takes
   * one record per `POST /v1/streams/<name>`. This is how anything Cloudflare cannot acquire
   * natively gets in: a social network's API, a mailbox behind OAuth, a browser on your own
   * machine. The stream exists whether or not anything publishes or subscribes yet, and any
   * number of subscriptions can read it. `T` is the shape of the JSON published.
   */
  custom: <T = unknown>(options: CustomOptions): SourceStream<T> =>
    stream([{ spec: spec("custom", { name: options.name }), match: options.match }]),
};

export function declarations(source: unknown): ReadonlyArray<SourceDecl> {
  const decls = (source as Partial<SourceStream>)[Declared];
  if (!decls) throw new Error("Expected a source created with Source.web, Source.search, Source.email and so on");
  return decls;
}
