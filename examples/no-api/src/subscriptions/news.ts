import { Effect, Schema, Stream } from "effect";
import { Clef, Destination, Source, Subscription } from "cf-subscriptions";
import { COMPETITOR, SITE, WEBHOOK } from "../competitor";

/** What Browser Run's model is asked to read off the changelog page. */
const Changelog = Schema.Struct({
  releases: Schema.Array(
    Schema.Struct({
      version: Schema.String.annotate({ description: "Version or release name exactly as shown, such as 2.4.0" }),
      date: Schema.String.annotate({ description: "Release date in ISO 8601 form, such as 2026-11-20" }),
      title: Schema.String.annotate({ description: "Headline of the release" }),
      summary: Schema.String.annotate({ description: "One or two sentences on what changed" }),
    }),
  ),
});

/**
 * What the web says about a competitor, as it says it.
 *
 * Two sources a feed reader cannot use. The web at large, through Cloudflare's Web Search API:
 * each query is run hourly, and a result that was not there before is an observation. And the
 * competitor's changelog, which has no feed: Browser Run renders it and its model reads it into
 * releases, keyed by version, so a new release is an observation and a reworded one is not.
 */
export default Subscription.define("competitor-news", {
  stream: Stream.mergeAll(
    [
      // A search becomes a subscription. Exa for news-like queries; `ceramic` and `linkup` also work.
      Source.search({
        queries: [`"${COMPETITOR}" launches`, `"${COMPETITOR}" pricing`, `"${COMPETITOR}" outage`],
        provider: "exa",
        every: "1 hour",
        // The first run is a baseline: today's results are what is already known.
        backfill: 0,
      }),

      // A page with no API and no feed, turned into one by the `json` Quick Action.
      Source.browser({
        url: `${SITE}/changelog`,
        extract: { prompt: "List every release on this changelog, newest first.", schema: Changelog },
        items: "releases",
        key: "version",
        // Only these decide whether a release changed. The model's wording of the summary drifts.
        compare: ["version", "date", "title"],
        every: "1 hour",
      }),
    ],
    { concurrency: "unbounded" },
  ).pipe(
    Subscription.persist({ retention: "90 days" }),

    // Three queries find the same article. One event.
    Subscription.deduplicate(),

    // Search results are mostly other people's pages. Clef-flash keeps only what is news about
    // the competitor itself; a release from its own changelog passes trivially.
    Stream.filterEffect(
      Clef.matches(`Does this report something ${COMPETITOR} itself did or announced: a launch, a price change, an outage, a release?`, {
        model: "clef-flash",
        threshold: 0.7,
      }),
    ),

    Stream.mapEffect((observation) =>
      Effect.succeed({
        url: observation.url,
        // Search results carry their query; changelog releases carry their version.
        from: observation.contentType.includes("search-result") ? "search" : "changelog",
        text: observation.text.slice(0, 2000),
      }),
    ),
  ),

  destinations: [Destination.webhook(WEBHOOK)],
});
