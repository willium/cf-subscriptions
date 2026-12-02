# Paying for speed and publisher-native subscriptions

**Proposal:** offer conservative public observation at low cost, charge for faster detection, reserved capacity, and longer retention, and build a two-sided subscription relationship where publishers can expose authoritative push events with explicit identity, permissions, and monetization.

This document explores two participants:

- **Subscribers** who want relevant external and internal changes delivered reliably without running polling infrastructure.
- **Publishers** who want fewer repeated origin requests, visibility into who subscribes, and optional paid tiers for fresher, structured, authoritative events.

The commercial model is not built. The repo implements shared sources within one deployment and per-run metrics.
Product availability, publisher incentives, and payment terms require customer discovery before implementation.

## Where the time goes

Detection latency has three main components:

| Component | Effect | Possible control |
|---|---|---|
| Polling interval | A 30-second interval adds about 15 seconds on average for uniformly timed changes | Check more often, within site policy |
| Network distance | Source and destination placement affect request time | Place pollers and delivery closer to endpoints |
| Model execution | Inference and capacity waits add processing delay | Filter early and reserve capacity where available |

So speed is something you sell by checking more often, running closer, and reserving capacity, not by running on faster machines.

## Shared observation economics and publisher tiers

Consider 100 subscribers checking the same public source every 5 minutes:

| Acquisition model | Requests per day | Origin impact |
|---|---|---|
| Independent polling (100 subscribers × 288 checks/day) | 28,800 | Repeated origin load; publisher receives no payment unless billing each client |
| Shared Cloudflare observation | 288 | 99.0% fewer source requests (idealized model assuming identical public content, cadence, and vantage point) |
| Publisher-native push | Only on change | Eliminates polling altogether; builds on the precedent of [Crawler Hints](https://developers.cloudflare.com/cache/how-to/crawler-hints/) |

Sharing is useful only when subscribers can safely receive the same content.

That is the arrangement Cloudflare Subscriptions could offer. A publisher behind Cloudflare decides how its information can be subscribed to, path by path, alongside [managed robots.txt](https://developers.cloudflare.com/bots/additional-configurations/managed-robots-txt/) and [AI Crawl Control](https://developers.cloudflare.com/ai-crawl-control/):

| Publisher's choice | What subscribers get |
|---|---|
| Not subscribable | Nothing. Subscriptions honors it like any other `robots.txt` directive. |
| Public / free | Periodically updated checks at the publisher's chosen interval, at no charge. |
| Authenticated | Direct change notifications for authorized subscribers. |
| Paid tiers | Immediate structured events with provenance, priced per subscriber rather than per request. |

The developer should not need to build three different integrations: changing the access tier changes how the subscription acquires its information without changing downstream code.

The proposed client would use [Web Bot Auth](https://developers.cloudflare.com/bots/reference/bot-verification/web-bot-auth/) and verified identity.

- Publishers need visibility into the subscriber and its access tier.
- An intermediary may also need to attribute the end subscriber.
- Forwarded identity is a design dependency, not a capability implemented here.

See [verified bot documentation](https://developers.cloudflare.com/bots/concepts/bot/verified-bots/) for the current identity model.

### Pricing per subscriber, not per request

[Monetization Gateway](https://developers.cloudflare.com/monetization-gateway/) and [x402](https://developers.cloudflare.com/agents/tools/payments/x402/) are potential payment components.
Per-request prices make frequent checking expensive:

| Illustrative rate: $0.001 per request | Requests per day | Daily cost |
|---|---|---|
| One check per minute | 1,440 | $1.44 |
| One check per second | 86,400 | $86.40 |

These figures illustrate the pricing model; they are not a current service quote.

Per-request pricing also breaks once fetches are shared: if one fetch serves a hundred subscribers, the publisher is paid for one request while a hundred subscribers receive the result.

A proposed subscriber model would work as follows:

1. The publisher sets a price per subscriber and access tier.
2. Cloudflare acquires the resource once for compatible subscribers (or accepts publisher-pushed events directly).
3. Cloudflare charges each subscriber and settles with the publisher.

This requires subscriber metering and settlement for shared fetches.
Existing payment components would not, by themselves, supply that subscription model.

### Sites that say no, and sites that cannot answer

- If a site refuses access, Subscriptions must not read it.
- A paid subscriber cannot override that policy.
- The product would sell the fastest acquisition the site permits.

Some sources will not configure paid access: regulators, central banks, government statistics offices, or sites outside Cloudflare.
For those sources:

- Use conditional requests, conservative intervals, and crawl directives.
- Do not assume permission to sell faster checks.
- Charge only for permitted processing, delivery, or retention services.

See [verified bot requirements](https://developers.cloudflare.com/bots/concepts/bot/verified-bots/) for acquisition constraints.

## Customers pay for the pipeline and downstream compute

Whatever the publisher's choice, everything after acquisition is Cloudflare's own, and every subscription is a source of recurring downstream workloads across the platform:

| Revenue layer | Mechanism |
|---|---|
| Acquisition | Managed checks, Browser Run execution, persistent connectors |
| Processing | Clef, Clairic, Workers AI text models, custom transformations |
| Delivery & history | Queues, K2 event retention, replay |
| Downstream compute | Workers, Workflows, Agents, Sandboxes |
| Downstream storage | D1, R2, Basin |
| Publisher monetization | Facilitating paid access to authoritative events and data |

The pipeline itself can also be offered in tiers:

| What | Standard | Paid |
|---|---|---|
| Model steps | Shared capacity, or the [Workers AI Batch API](https://developers.cloudflare.com/workers-ai/features/batch-api/) for subscriptions that can wait. The Batch API is fulfilled eventually instead of failing when capacity is short. | Reserved capacity for Clef, Clairic and text models, so a subscription does not wait behind anyone else's. Workers AI's documentation does not describe reserved capacity, so this would be new. |
| Placement | Wherever Cloudflare puts it. | The source's poller placed near the source with a [Durable Object location hint](https://developers.cloudflare.com/durable-objects/reference/data-location/), and delivery placed near the destination with [Workers placement](https://developers.cloudflare.com/workers/configuration/placement/). |
| Delivery | A shared delivery queue. | A queue per tier with higher [consumer concurrency](https://developers.cloudflare.com/queues/configuration/consumer-concurrency/). |
| Retention | 30 days of observations for replay. | Longer retention in [R2](https://developers.cloudflare.com/r2/), so a subscription can be rewritten and replayed against a year of history. |

Most of this is configuration of products that exist. The metering does too: every run already writes its duration, tokens and outcome to [Workers Analytics Engine](https://developers.cloudflare.com/analytics/analytics-engine/), which is what a bill would be built from.

## Who pays

| Buyer | Sources or workflow | Proposed reason to pay |
|---|---|---|
| Event-driven finance & research | Filings, press releases, central bank statements, prediction markets, public data releases | Detection within seconds, timestamps, source evidence, and Basin retention without running analysis continuously |
| Commerce & operations | Competitor prices, supplier portals, inventory | Structured updates and permitted acquisition |
| Security & SDLC | Advisories, CVEs, vendor API changes, regulations, terms | Reliable delivery, retention, replay, and waking coding agents to propose PRs |
| Persistent agents | Agents creating subscriptions that outlive their session | Avoid repeated model work while nothing material has changed |

The finance use case concerns public news arriving over seconds.
Exchange-colocated, microsecond trading is outside the proposed scope.

## Rules that keep it trustworthy

Sites behind Cloudflare are Cloudflare's customers. The arrangement only works if they believe Cloudflare is on their side, so some things should be ruled out from the start:

| Rule | Product requirement |
|---|---|
| Publisher consent | Do not sell change notifications without the publisher's agreement |
| Equal treatment within a tier | Do not sell earlier position in the same delivery fan-out |
| Subscriber visibility | Show publishers subscribers and revenue, with account identity where available |
| Free default | Keep a conservative polling tier available without payment |

Tiers may differ in acquisition frequency. Equal delivery priority is a policy goal, not a promise of simultaneous network arrival.

## What exists and what does not

| Category | Components to assess |
|---|---|
| Identity and access policy | Verified bots, Web Bot Auth, BotBase, managed `robots.txt`, AI Crawl Control, Crawler Hints |
| Execution and placement | Durable Object location hints, Workers placement, Queue consumer concurrency |
| Inference and measurement | Workers AI Batch API, Analytics Engine |
| Payment candidates | Monetization Gateway, x402, [Pay Per Crawl](https://developers.cloudflare.com/ai-crawl-control/features/pay-per-crawl/what-is-pay-per-crawl/) |

Availability, eligibility, and commercial terms must be checked before relying on these components.

**New work required:**

- Per-subscriber pricing and settlement for shared fetches.
- Publisher-approved push notifications for content changes.
- Publisher controls for access tiers, permissions, provenance, and subscribers.
- Reserved model capacity and tier scheduling.

In this repository: shared sources that run at the fastest interval any subscription asked for, and per-run metering. Tiers, payments, Web Bot Auth signing, publisher push, and multi-tenancy are not built. The biggest unresolved question is whether publishers have enough incentive to participate; the publisher side requires customer discovery, not just a technical implementation.
