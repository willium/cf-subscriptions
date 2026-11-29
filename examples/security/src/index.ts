import { Effect } from "effect";
import { Watches } from "cf-watches/worker";
import { topicMonitor } from "./watches/monitor";
import security from "./watches/security";

/**
 * The whole Worker. Watches defined in code are registered on deploy; watches defined as plans
 * are created through the API at any time and run in the same place.
 */
export default Watches.worker({
  watches: [security],
  templates: [topicMonitor],

  // Functions that a plan stored in the database can call by name.
  operators: {
    "word-count": (input) => Effect.succeed({ words: String((input as { text?: string }).text ?? "").split(/\s+/).filter(Boolean).length }),
  },
});

export { ReplayWorkflow, SourceObject, WatchObject } from "cf-watches/worker";
export { SecurityAgent } from "./agent";
