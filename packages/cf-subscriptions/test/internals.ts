import { env } from "cloudflare:workers";
import { attemptDelivery } from "../src/runtime/deliver";
import { makeRuntime } from "../src/runtime/runtime";

/** Direct access to one runtime function, for tests that would otherwise wait hours of backoff. */
export const deliver = (deliveryId: string) =>
  attemptDelivery(makeRuntime(env as never, { subscriptions: new Map(), templates: new Map(), operators: {} }), deliveryId);
