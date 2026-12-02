import type { SubscriptionEvent } from "./types";

export const MCP_PROTOCOL_VERSION = "2026-07-28";
export const MCP_EVENTS_CAPABILITY = "io.modelcontextprotocol/events";
export const MCP_SUBSCRIPTION_ID_META = "io.modelcontextprotocol/subscriptionId";

export interface McpEventOccurrence {
  readonly eventId: string;
  readonly name: string;
  readonly timestamp: string;
  readonly data: unknown;
  readonly cursor: string;
  readonly _meta: Readonly<Record<string, unknown>>;
}

/** Converts an emitted subscription event into a SEP-3415 event occurrence. */
export function toMcpOccurrence(eventName: string, event: SubscriptionEvent, seq: number): McpEventOccurrence {
  const meta: Record<string, unknown> = {
    "cf-subscriptions/subscriptionId": event.subscriptionId,
    "cf-subscriptions/subscriptionVersion": event.subscriptionVersion,
    "cf-subscriptions/observationIds": [...event.observationIds],
  };
  if (event.decision) meta["cf-subscriptions/decision"] = event.decision;
  return {
    eventId: event.id,
    name: eventName,
    timestamp: event.createdAt,
    data: event.data,
    cursor: String(seq),
    _meta: meta,
  };
}
