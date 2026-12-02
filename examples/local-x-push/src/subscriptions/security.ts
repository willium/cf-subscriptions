import { Schema, Stream } from "effect";
import { Clairic, Clef, Destination, Subscription } from "cf-subscriptions";
import { xNotifications } from "../source";

export const SecurityTip = Schema.Struct({
  product: Schema.String.annotate({ description: "Affected software, library, or vendor" }),
  cve: Schema.optional(Schema.String.annotate({ description: "CVE identifier if mentioned" })),
  summary: Schema.String.annotate({ description: "One-sentence summary of the vulnerability or incident" }),
});

/**
 * Subscription 2: reads the exact same stream as `x-breaking-news`, over the same connection, with
 * completely independent matching, extraction, and destination.
 */
export default Subscription.define("x-security-tips", {
  stream: xNotifications({
    contains: ["CVE-", "0day", "zero-day", "RCE", "vulnerability", "compromised"],
  }).pipe(
    Subscription.persist({ retention: "90 days" }),
    Subscription.deduplicate(),
    Stream.mapEffect(Clairic.extract(SecurityTip)),
    Stream.filterEffect(
      Clef.matches("Is this a credible vulnerability disclosure or active exploitation report?", {
        model: "clef-flash",
        threshold: 0.65,
      }),
    ),
  ),

  destinations: [Destination.webhook("https://hooks.example.com/security-tips")],
});
