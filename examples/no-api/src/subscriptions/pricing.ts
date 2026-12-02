import { Effect, Stream } from "effect";
import { Destination, Source, Subscription } from "cf-subscriptions";
import { readPricing } from "../browser/pricing";
import { SITE, WEBHOOK } from "../competitor";

interface Plan {
  readonly plan: string;
  readonly price: string | null;
  readonly limits: ReadonlyArray<string>;
}

/**
 * A competitor's prices, from a page that only shows them after two clicks.
 *
 * Browser Run runs `readPricing` every six hours and returns one item per plan. Each plan is
 * keyed by name and compared on price and limits only, so an observation is a plan that is new
 * or whose price or limits changed. Nothing here needs a model: the browser does the reading and
 * the comparison is exact.
 */
export default Subscription.define("competitor-pricing", {
  stream: Source.browser<Plan>({
    url: `${SITE}/pricing`,
    script: readPricing,
    items: "",
    key: "plan",
    compare: ["price", "limits"],
    every: "6 hours",
  }).pipe(
    Subscription.persist({ retention: "365 days" }),
    Stream.mapEffect((observation) =>
      Effect.succeed({
        plan: observation.data.plan,
        price: observation.data.price,
        limits: observation.data.limits,
        // The observation this one replaces, so a receiver can show the old price beside the new.
        previousObservationId: observation.previousId ?? null,
        page: observation.url,
      }),
    ),
  ),

  destinations: [Destination.webhook(WEBHOOK)],
});
