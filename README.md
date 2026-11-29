# Watches

**A product sketch for Cloudflare:** tell software when something relevant changes.

A watch reads sources, filters observations, and sends matching events to an agent, Workflow, Queue, or HTTP endpoint.
The watch continues when no client is connected.

```text
Sources → Observations → Watch steps → Events → Destinations
```

This repo makes the proposal concrete enough to discuss its API, behavior, and product boundaries.
It is a prototype, with no live deployment validation.

## The problem

An application that needs to react to external changes must usually assemble several parts:

- Poll a source or receive a webhook.
- Track what it has already seen.
- Decide whether a change matters.
- Deliver work and retry failures.
- Explain why it acted or ignored an observation.

Watches puts those parts behind one subscription. An agent can wait for relevant work instead of repeatedly checking sources.

## Example uses

| Example | User intent | What it demonstrates |
|---|---|---|
| [Security](examples/security/README.md) | “Investigate vulnerabilities that affect our dependencies.” | Several sources, typed extraction, customer context, and an agent handoff |
| [Pages without APIs](examples/no-api/README.md) | “Tell me when prices or supplier orders change.” | Search, browser extraction, authenticated pages, and stable change detection |
| [Corroborated news](examples/prediction-market/README.md) | “Act after independent reports agree.” | Evidence across observations, time windows, and a separate action policy |

## Why Cloudflare?

| Product connection | Value |
|---|---|
| Workers and Durable Objects | Run acquisition and keep source cursors and watch state |
| Queues, D1, and R2 | Recover interrupted work and retain observations, events, and traces |
| Workers AI and Vectorize | Extract fields, filter reports, and identify duplicate evidence |
| Browser Run and Web Search | Read sources that do not provide a usable feed or API |
| Agents and Workflows | Start durable work when a watch emits an event |

The prototype shares a source between watches in one deployment.
A managed service could share public acquisition across accounts and give site owners control over access.
Cross-account sharing and site controls are proposals.

## Product boundaries

| Watches owns | The consumer owns |
|---|---|
| Source checks and change detection | Business actions after an event |
| Filtering and evidence | Investigation, trading, or other domain logic |
| Event delivery and retries | Deduplication of repeated deliveries |
| Observation history, traces, and replay | Approval rules for consequential actions |

Sources include pages, feeds, APIs, search, browsers, email, and webhooks.
External connectors can push custom observations. The prototype does not provide a service-specific integration catalog.

## Questions for discussion

- Is Watches a standalone product, an Agents capability, or a Workflows trigger?
- Should the main interface be code, JSON plans, or configurable templates?
- Which sources benefit enough from managed acquisition to justify the cost?
- What detection delay and delivery guarantees should customers expect?
- Would customers pay for faster checks, longer history, or site-approved access?

## What is implemented?

| Area | Status |
|---|---|
| Polling, filtering, durable state, retries, and replay | Implemented in one Worker deployment |
| Runtime tests | Use workerd with Cloudflare storage and execution components |
| Models, Vectorize, search, and browser calls | Tested with stand-ins; live behavior remains unverified |
| Tenant isolation, quotas, and adaptive polling | Not built |
| Customer demand, operating cost, and managed-service scale | Not validated |

Continue with the [API sketch](packages/cf-watches/README.md), [architecture](docs/architecture.md), or [business proposal](docs/business-model.md).
