import { Effect, Schema, Stream } from "effect";
import { Clef, Source, Subscription } from "cf-subscriptions";

/**
 * A template: this code is deployed once, and an application creates as many instances as it
 * likes at runtime, each with its own pages, feeds and question.
 *
 *   POST /v1/templates/topic-monitor/instances
 *   { "name": "acme-pricing", "input": { "pages": ["https://acme.example/pricing"], "feeds": [], "question": "Does this announce a price change?" } }
 */
export const topicMonitor = Subscription.template("topic-monitor", {
  input: Schema.Struct({
    pages: Schema.Array(Schema.String),
    feeds: Schema.Array(Schema.String),
    question: Schema.String,
    threshold: Schema.optional(Schema.Number),
  }),

  build: (config) =>
    Stream.mergeAll(
      [
        ...(config.pages.length > 0 ? [Source.web({ urls: config.pages, every: "5 minutes" })] : []),
        ...(config.feeds.length > 0 ? [Source.rss({ urls: config.feeds, every: "5 minutes" })] : []),
      ] as ReadonlyArray<ReturnType<typeof Source.web> | ReturnType<typeof Source.rss>>,
      { concurrency: "unbounded" },
    ).pipe(
      Subscription.deduplicate(),
      // Clef-flash: the hot-path model, for a question asked of everything that changes.
      Stream.filterEffect(Clef.matches(config.question, { model: "clef-flash", threshold: config.threshold ?? 0.7 })),
      Stream.mapEffect((observation) => Effect.succeed({ url: observation.url, text: observation.text.slice(0, 4000) })),
    ),
});
