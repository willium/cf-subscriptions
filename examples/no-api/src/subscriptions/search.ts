import { Effect, Schema, Stream } from "effect";
import { Clef, Source, Subscription } from "cf-subscriptions";

/**
 * Any search, as a subscription. Deployed once; an application creates one per question its users ask,
 * at runtime, with no deploy:
 *
 *   POST /v1/templates/web-search/instances
 *   { "name": "durable-objects-outages",
 *     "input": { "queries": ["Durable Objects outage"], "question": "Does this report a current outage?" } }
 *
 * Each query is run on the schedule. A result that was not in the results before is an
 * observation, Clef-flash asks the question of it, and what passes is an event.
 */
export const webSearch = Subscription.template("web-search", {
  input: Schema.Struct({
    queries: Schema.Array(Schema.String),
    question: Schema.String,
    provider: Schema.optional(Schema.Literals(["ceramic", "exa", "linkup"])),
    every: Schema.optional(Schema.String),
  }),

  build: (config) =>
    Source.search({ queries: config.queries, provider: config.provider, every: config.every ?? "1 hour" }).pipe(
      Subscription.deduplicate(),
      Stream.filterEffect(Clef.matches(config.question, { model: "clef-flash", threshold: 0.7 })),
      Stream.mapEffect((observation) =>
        Effect.succeed({ url: observation.data.url, title: observation.data.title, description: observation.data.description, query: observation.data.query }),
      ),
    ),
});
