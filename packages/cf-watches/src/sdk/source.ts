import { Duration, Effect, Schedule, Stream } from "effect";
import type { MatchConfig, Observation, SourceDecl, SourceSpec } from "../core/types";
import { durationMs } from "../core/util";
import { WatchRuntime } from "./runtime";

/**
 * Sources are both things at once: a declaration the platform can read, and an Effect Stream a
 * watch can compose. The stream never polls anything itself. It asks the runtime for the
 * observations this source contributes to the current run.
 */
export const Declared: unique symbol = Symbol.for("cf-watches/Source");

export interface SourceStream<T = unknown> extends Stream.Stream<Observation<T>, never, WatchRuntime> {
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

export interface XOptions extends Polled {
  readonly accounts: ReadonlyArray<string>;
  readonly match?: Pick<MatchConfig, "contains" | "excludeReposts" | "where">;
}

export interface GmailOptions {
  readonly account: string;
  readonly match?: Pick<MatchConfig, "from" | "subject" | "contains" | "where">;
}

export interface CustomOptions {
  /** Anything can push observations to `/v1/sources/custom/<name>/observations`. */
  readonly name: string;
  readonly match?: MatchConfig;
}

const DEFAULT_INTERVAL_MS = 5 * 60_000;
const MIN_INTERVAL_MS = 5_000;

function interval(options: Polled): number {
  let ms = DEFAULT_INTERVAL_MS;
  if (options.every !== undefined) ms = durationMs(options.every);
  else if (options.schedule) ms = firstDelay(options.schedule) ?? DEFAULT_INTERVAL_MS;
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

function urlsOf(options: OneOrMany): ReadonlyArray<string> {
  return options.urls ?? [options.url];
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
      const runtime = yield* WatchRuntime;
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
export interface Email {
  readonly from: string;
  readonly to: ReadonlyArray<string>;
  readonly subject: string;
  readonly text: string;
  readonly html?: string;
  readonly messageId?: string;
  readonly date?: string;
}
export interface Post {
  readonly author: string;
  readonly text: string;
  readonly isRepost?: boolean;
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

  /** Mail delivered to an address by Email Routing. An observation is a message. */
  email: (options: EmailOptions): SourceStream<Email> =>
    stream([{ spec: spec("email", { inbox: options.inbox.toLowerCase() }), match: options.match }]),

  /** HTTP requests sent to this Worker. An observation is a request. */
  webhook: <T = unknown>(options: WebhookOptions): SourceStream<T> =>
    stream([{ spec: spec("webhook", { name: options.name, verify: options.verify }), match: options.match }]),

  /**
   * Posts from X accounts. X is outside Cloudflare, so this declares the source and its matching
   * and leaves acquisition to a connector that pushes posts in. See `Source.custom`.
   */
  x: (options: XOptions): SourceStream<Post> =>
    stream(
      options.accounts.map((account) => ({
        spec: spec("x", { account: account.replace(/^@/, "").toLowerCase() }),
        match: options.match,
      })),
    ),

  /** A Gmail mailbox. Outside Cloudflare; declared here, fed by a connector. */
  gmail: (options: GmailOptions): SourceStream<Email> =>
    stream([{ spec: spec("gmail", { account: options.account.toLowerCase() }), match: options.match }]),

  /** A source you feed yourself, over the push API. */
  custom: <T = unknown>(options: CustomOptions): SourceStream<T> =>
    stream([{ spec: spec("custom", { name: options.name }), match: options.match }]),
};

export function declarations(source: unknown): ReadonlyArray<SourceDecl> {
  const decls = (source as Partial<SourceStream>)[Declared];
  if (!decls) throw new Error("Expected a source created with Source.web, Source.rss, Source.email and so on");
  return decls;
}
