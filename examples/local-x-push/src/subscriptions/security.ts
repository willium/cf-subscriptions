import { Schema, Stream } from "effect";
import { Clairic, Clef, Destination, Source, Subscription } from "cf-subscriptions";
import { X_SOURCE_NAME, type XSignal } from "../signal";

export const SecurityTip = Schema.Struct({
  product: Schema.String.annotate({ description: "Affected software, library, or vendor" }),
  cve: Schema.optional(Schema.String.annotate({ description: "CVE identifier if mentioned" })),
  summary: Schema.String.annotate({ description: "One-sentence summary of the vulnerability or incident" }),
});

/**
 * Subscription 2: consumes the exact same `x-notifications` source as `x-breaking-news`, with
 * completely independent matching, extraction, and destination.
 */
export default Subscription.define("x-security-tips", {
  stream: Source.custom<XSignal>({
    name: X_SOURCE_NAME,
    match: {
      contains: ["CVE-", "0day", "zero-day", "RCE", "vulnerability", "compromised"],
    },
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
