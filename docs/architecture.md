# Architecture

The prototype runs in one Worker. Durable Objects hold source and subscription state, and queues keep processing separate from delivery retries.

## Data flow and ownership

| Stage | Cloudflare component | Stored state or output | Code |
|---|---|---|---|
| Acquire | Worker handlers and source Durable Objects | Cursors, fingerprints, backoff, open WebSocket connections (`Source.websocket`), hibernating publisher sockets (`/v1/streams/<name>`), and a source outbox | [SourceObject](../packages/cf-subscriptions/src/runtime/source-object.ts), [Polling](../packages/cf-subscriptions/src/runtime/poll.ts) |
| Store | R2 and D1 | Raw content and observation records | [Observations](../packages/cf-subscriptions/src/runtime/observations.ts) |
| Process | Queue consumer and Effect steps | Run traces, events, and delivery records | [Processing](../packages/cf-subscriptions/src/runtime/process.ts) |
| Accumulate | Subscription Durable Object | Deduplication, counters, and comparisons | [Subscription state](../packages/cf-subscriptions/src/runtime/subscription-object.ts) |
| Deliver | Worker and delivery queue | Receipts, retries, and dead deliveries | [Delivery](../packages/cf-subscriptions/src/runtime/deliver.ts) |
| Wake harnesses | Worker `POST /mcp` and Subscription DO | MCP Events (`io.modelcontextprotocol/events`, SEP-3415): discovery, poll, push SSE, signed webhooks | [MCP Events](../packages/cf-subscriptions/src/runtime/mcp.ts) |
| Replay | Workflows | Results for retained observations; no delivery | [Replay](../packages/cf-subscriptions/src/runtime/replay.ts) |
| Maintain | Cron Triggers | Registration, overdue work repair, stale source restarts, and retention cleanup | [Runtime](../packages/cf-subscriptions/src/runtime/runtime.ts) |

The `/mcp` endpoint uses Streamable HTTP. Requests such as `events/poll` return JSON, while `events/stream` sends server-sent events from the same endpoint. [Cloudflare’s Streamable HTTP write-up](https://blog.cloudflare.com/streamable-http-mcp-servers-python/)

## Execution rules

- **Shared sources:** identical sources share acquisition within one deployment—one poller at the shortest requested interval, or one open WebSocket connection.
- **Separate rules:** subscriptions can share a source without sharing filters.
- **One observation per run:** ordinary stream state ends with the run. Durable steps keep state across observations.
- **Explicit evidence:** events refer to their input observations. Traces record processing steps and outcomes.
- **No guaranteed arrival order:** `Subscription.changed` protects newer values from older observations. `Subscription.scan` uses processing order.
- **Replay without action:** replay records results but never delivers to destinations.

## Failure handling

| Failure | Prototype behavior |
|---|---|
| Poll or message handoff interrupted | Retry from the source outbox |
| Source request or stream fails | Back off with jitter (honor `Retry-After` on HTTP); reconnect WebSockets with backoff and report failing after 3 consecutive errors |
| Source goes quiet without erroring | Cron marks polled and WebSocket sources stale and restarts them |
| Run fails | Retry using completed outputs in the recorded trace |
| Model output is invalid | Record `invalid` separately from a filtered result |
| Destination fails | Retry independently of other destinations; retain exhausted deliveries as dead |
| Stored work becomes overdue | Cron requeues it |

Stable IDs prevent duplicate records. Delivery is still at-least-once, so receivers need to handle repeats safely. The runtime stores the trace at the end of a run, not after each step.

## Security and product boundaries

| Boundary | Prototype behavior |
|---|---|
| Management | One API token for the API, `/mcp`, and dashboard |
| Outbound requests | HTTP(S)/WS(S) public-URL checks and signed webhook delivery (Standard Webhooks; MCP webhook secrets encrypted at rest with AES-GCM) |
| Inbound webhooks | Verification when the source declares `verify`; otherwise requests are accepted |
| Credentials | Sources reference environment secrets by name |
| Browser scripts | Execute in Browser Run with the supplied secrets |
| Customer isolation | One deployment; no managed multi-tenant isolation |

## What remains unproven?

- Live behavior of model, Vectorize, search, and browser integrations. Tests use stand-ins.
- Cost per observation, model step, and delivered event.
- Scale and isolation across customer accounts.
- Detection and delivery targets under source or destination failures.
- Native internal event integration (Cloudflare Queues Event Subscriptions, D1 change data capture, Basin Pipelines) and publisher-native push—specifically, when a rule should run in a Worker and a Durable Object versus on Arroyo.

[Walkthrough](https://willium.github.io/cf-subscriptions/) · [Tests](../packages/cf-subscriptions/test) · [API reference](../packages/cf-subscriptions/README.md) · [Overview](../README.md)
