import { Effect, Stream } from "effect";
import { Clef, Destination, Subscription, Where } from "cf-subscriptions";
import { xNotifications } from "../source";

/**
 * Subscription 1: reads the bridge's stream for breaking industry posts from a short list of
 * accounts, then asks Clef-flash whether the post actually breaks news.
 *
 * Notifications from other accounts are dropped at step 0 (`match`) before any model runs.
 */
export default Subscription.define("x-breaking-news", {
  stream: xNotifications({
    where: Where.field("data.handle").in(["@reuters", "@bloomberg", "@deadline", "@variety", "@007"]),
  }).pipe(
    Subscription.persist({ retention: "30 days" }),
    Subscription.deduplicate(),
    Stream.filterEffect(
      Clef.matches("Does this post announce concrete breaking news rather than commentary or a teaser?", {
        model: "clef-flash",
        threshold: 0.7,
      }),
    ),
    Stream.mapEffect((obs) =>
      Effect.succeed({
        handle: obs.data.handle ?? null,
        title: obs.data.title,
        text: obs.data.text,
        url: obs.data.url ?? null,
      }),
    ),
  ),

  destinations: [Destination.webhook("https://hooks.example.com/breaking-news")],
});
