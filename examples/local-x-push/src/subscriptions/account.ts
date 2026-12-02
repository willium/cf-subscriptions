import { Effect, Schema, Stream } from "effect";
import { Clef, Source, Subscription } from "cf-subscriptions";
import { X_SOURCE_NAME, type XSignal } from "../signal";

/**
 * A template over the same `x-notifications` source. Any application or agent can subscribe to a
 * new set of handles and question at runtime with one API call, without changing or restarting the
 * local Mac bridge:
 *
 *   POST /v1/templates/x-account-topic/instances
 *   { "name": "cf-launches", "input": { "handles": ["@cloudflare"], "question": "Does this announce a product launch?" } }
 */
export const accountTopic = Subscription.template("x-account-topic", {
  input: Schema.Struct({
    handles: Schema.Array(Schema.String),
    question: Schema.String,
    threshold: Schema.optional(Schema.Number),
  }),

  build: (config) =>
    Source.custom<XSignal>({
      name: X_SOURCE_NAME,
      match: config.handles.length > 0 ? { from: config.handles } : undefined,
    }).pipe(
      Subscription.deduplicate(),
      Stream.filterEffect(Clef.matches(config.question, { model: "clef-flash", threshold: config.threshold ?? 0.7 })),
      Stream.mapEffect((obs) =>
        Effect.succeed({
          handle: obs.data.handle ?? null,
          text: obs.data.text,
          url: obs.url ?? null,
        }),
      ),
    ),
});
