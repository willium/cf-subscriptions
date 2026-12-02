/**
 * Cloudflare Subscriptions: make the world outside a program a native input to its execution.
 *
 *   Sources → Observations → Subscriptions → Events → Destinations
 *
 * This entry point is the SDK: defining subscriptions and plans, and the management client.
 * The Worker runtime is in "cf-subscriptions/worker".
 */
export { Subscription, type SubscriptionDefinition, type SubscriptionOptions, type SubscriptionTemplate } from "./sdk/subscription";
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
export { type ClientConfig, Subscriptions, SubscriptionsClient, SubscriptionsError } from "./sdk/client";
export { type Published, Publisher, type PublisherOptions, type PublisherState } from "./sdk/publisher";
export { type RegisteredOperator, StepFailed, StepInvalid, SubscriptionRuntime } from "./sdk/runtime";
export { verifySignature } from "./core/sign";
export { MCP_EVENTS_CAPABILITY, MCP_PROTOCOL_VERSION, MCP_SUBSCRIPTION_ID_META, type McpEventOccurrence } from "./core/mcp";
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
  SubscriptionEvent,
} from "./core/types";
