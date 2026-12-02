import { type MatchConfig, Source } from "cf-subscriptions";
import type { XSignal } from "./signal";

/**
 * Where the bridge on your Mac serves its stream, through a tunnel. Replace the hostname with
 * your own. Subscriptions connects to this; the bridge never connects to Subscriptions.
 */
export const X_BRIDGE_URL = "wss://x-bridge.example.com/notifications";

/**
 * The bridge's stream as a source. Every subscription built on it shares one connection, which
 * exists only while at least one of them is active. There is nothing here specific to a Mac:
 * the same source reads any stream served over a WebSocket.
 */
export const xNotifications = (match?: Pick<MatchConfig, "contains" | "where">) =>
  Source.websocket<XSignal>({
    url: X_BRIDGE_URL,
    // The whole header value, e.g. "Bearer …", read from this Worker secret when connecting.
    headers: { authorization: { secret: "X_BRIDGE_AUTHORIZATION" } },
    key: "id",
    match,
  });
