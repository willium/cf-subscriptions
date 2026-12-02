import { Effect } from "effect";
import { Subscriptions } from "cf-subscriptions/worker";
import { topicMonitor } from "./subscriptions/monitor";
import security from "./subscriptions/security";

/**
 * The whole Worker. Subscriptions defined in code are registered on deploy; subscriptions defined as plans
 * are created through the API at any time and run in the same place.
 */
export default Subscriptions.worker({
  subscriptions: [security],
  templates: [topicMonitor],

  // Functions that a plan stored in the database can call by name.
  operators: {
    "word-count": (input) => Effect.succeed({ words: String((input as { text?: string }).text ?? "").split(/\s+/).filter(Boolean).length }),
  },
});

export { ReplayWorkflow, SourceObject, SubscriptionObject } from "cf-subscriptions/worker";
export { SecurityAgent } from "./agent";
