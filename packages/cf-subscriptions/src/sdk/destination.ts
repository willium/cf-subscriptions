import type { DestinationSpec } from "../core/types";

/**
 * Where a subscription's events go. Each destination is an existing Cloudflare product, or plain HTTP.
 * Subscriptions owns getting the event there, with retries and a delivery record. What the receiver
 * does next, including how long an agent takes to finish, is the receiver's.
 *
 * Destinations are data: they name bindings, they do not hold them. That is what lets them be
 * added and removed at runtime.
 */
export const Destination = {
  /**
   * A signed HTTP POST. The `webhook-id` header is stable across retries; receivers should treat
   * it as an idempotency key.
   */
  webhook: (target: string | { readonly url: string; readonly headers?: Readonly<Record<string, string>> }): DestinationSpec => ({
    type: "webhook",
    config: typeof target === "string" ? { url: target } : { url: target.url, headers: target.headers },
  }),

  /** A message on a Cloudflare Queue bound to this Worker. */
  queue: (options: { readonly binding: string }): DestinationSpec => ({ type: "queue", config: options }),

  /**
   * A new Cloudflare Workflow instance, with the event as its params. The instance id is derived
   * from the event, so a retried delivery cannot start a second one.
   */
  workflow: (options: { readonly binding: string }): DestinationSpec => ({ type: "workflow", config: options }),

  /**
   * A Cloudflare Agent. The event is handed to a method on the agent, which is expected to accept
   * the work and return; delivery succeeds when it does.
   *
   * `prompt` is passed to the agent as instructions, separately from the event. Event data comes
   * from the outside world and is never merged into it.
   */
  agent: (options: {
    /** The Durable Object binding of the Agent class. */
    readonly binding: string;
    /** Which agent instance to wake. */
    readonly name: string;
    /** Method to call. Defaults to `onSubscriptionEvent`. */
    readonly method?: string;
    readonly prompt?: string;
  }): DestinationSpec => ({ type: "agent", config: options }),

  /** An RPC call to another Worker over a service binding. */
  service: (options: { readonly binding: string; readonly method?: string }): DestinationSpec => ({
    type: "service",
    config: options,
  }),
};
