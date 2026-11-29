/**
 * Watches: subscribe software and agents to the outside world.
 *
 *   Sources → Observations → Watches → Events → Destinations
 *
 * This entry point is the SDK: defining watches and plans, and the management client.
 * The Worker runtime is in "cf-watches/worker".
 */
export { Watch, type WatchDefinition, type WatchOptions, type WatchTemplate } from "./sdk/watch";
export { Operator, Plan, type PlanStep, Where } from "./sdk/plan";
export {
  type BrowserScript,
  type BrowserScriptContext,
  type Email,
  type FeedEntry,
  type Page,
  type SearchResult,
  Source,
  type SourceStream,
} from "./sdk/source";
export { Destination } from "./sdk/destination";
export { Clairic, Clef, Decide, Extract, Llm } from "./sdk/models";
export { type ClientConfig, Watches, WatchesClient, WatchesError } from "./sdk/client";
export { type RegisteredOperator, StepFailed, StepInvalid, WatchRuntime } from "./sdk/runtime";
export { verifySignature } from "./core/sign";
export type {
  Decision,
  DestinationSpec,
  MatchConfig,
  Observation,
  ObservationEnvelope,
  Predicate,
  RunStatus,
  SourceDecl,
  StepTrace,
  WatchEvent,
} from "./core/types";
