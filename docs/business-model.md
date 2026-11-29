# Paying for speed

**Proposal:** offer free checks at conservative intervals, then charge for faster detection, reserved capacity, and longer history.

This document explores two buyers:

- Watch subscribers who need relevant changes delivered reliably.
- Site owners who could sell access while reducing repeated origin requests.

The commercial model is not built. The repo implements shared sources within one deployment and per-run metrics.
Product availability and payment terms require validation before implementation.

## Where the time goes

Detection latency has three main components:

| Component | Effect | Possible control |
|---|---|---|
| Polling interval | A 30-second interval adds about 15 seconds on average for uniformly timed changes | Check more often, within site policy |
| Network distance | Source and destination placement affect request time | Place pollers and delivery closer to endpoints |
| Model execution | Inference and capacity waits add processing delay | Filter early and reserve capacity where available |

So speed is something you sell by checking more often, running closer, and reserving capacity, not by running on faster machines.

## Site owners set the price for checking more often

Consider ten subscribers checking the same page every second:

| Acquisition model | Origin load | Commercial opportunity |
|---|---|---|
| Each subscriber polls separately | Ten requests per second | Site receives no payment unless it charges each client |
| Watches shares one fetch | One request per second | Site could receive a fee from each subscriber |

Sharing is useful only when subscribers can safely receive the same content.

That is the arrangement Watches could offer. A site behind Cloudflare decides how it can be watched, path by path, in a setting next to its [managed robots.txt](https://developers.cloudflare.com/bots/additional-configurations/managed-robots-txt/) and [AI Crawl Control](https://developers.cloudflare.com/ai-crawl-control/):

| Site's choice | What watchers get |
|---|---|
| Not watchable | Nothing. Watches honors it like any other `robots.txt` directive. |
| Free | Checks at the site's chosen interval, say once a minute, at no charge. |
| Priced tiers | Faster checks for a price the site sets: every 10 seconds for one price, every second for more. |
| Push | Notice of a change as soon as Cloudflare serves the new version, for the highest price. Only available to sites behind Cloudflare, and only if they opt in. |

The proposed client would use [Web Bot Auth](https://developers.cloudflare.com/bots/reference/bot-verification/web-bot-auth/) and verified identity.

- Site owners need visibility into the watcher and its access tier.
- An intermediary may also need to identify the end subscriber.
- Forwarded identity is a design dependency, not a capability implemented here.

See [verified bot documentation](https://developers.cloudflare.com/bots/concepts/bot/verified-bots/) for the current identity model.

### Pricing per subscriber, not per request

[Monetization Gateway](https://developers.cloudflare.com/monetization-gateway/) and [x402](https://developers.cloudflare.com/agents/tools/payments/x402/) are potential payment components.
Per-request prices make frequent checking expensive:

| Illustrative rate: $0.001 per request | Requests per day | Daily cost |
|---|---|---|
| One check per minute | 1,440 | $1.44 |
| One check per second | 86,400 | $86.40 |

These figures illustrate how the pricing works. They aren't a current service quote.

But per-request pricing breaks once fetches are shared. If one fetch serves a hundred subscribers, the site is paid for one request and a hundred watchers get the result. That is good for the watchers and bad for the site.

A proposed subscriber model would work as follows:

1. The site sets a price per subscriber and access tier.
2. Cloudflare acquires the resource once for compatible subscribers.
3. Cloudflare charges each subscriber and pays the site.

The model needs a way to meter subscribers and settle with publishers when fetches are shared. The existing payment components don't provide that on their own.

### Sites that say no, and sites that cannot answer

- If a site refuses access, Watches must not read it.
- A paid subscriber cannot override that policy.
- The product would sell the fastest acquisition the site permits.

Some sources will not set up paid access: regulators, central banks, government statistics offices, or sites outside Cloudflare. For those sources:

- Use conditional requests, conservative intervals, and crawl directives.
- Do not assume permission to sell faster checks.
- Charge only for permitted processing, delivery, or retention services.

See [verified bot requirements](https://developers.cloudflare.com/bots/concepts/bot/verified-bots/) for acquisition constraints.

## Customers pay for the pipeline

Whatever the site's choice, everything after the fetch is Cloudflare's own, and it can be sold in tiers.

| What | Standard | Paid |
|---|---|---|
| Model steps | Shared capacity, or the [Workers AI Batch API](https://developers.cloudflare.com/workers-ai/features/batch-api/) for watches that can wait. The Batch API is fulfilled eventually instead of failing when capacity is short. | Reserved capacity for Clef, Clairic and text models, so a watch does not wait behind anyone else's. Workers AI's documentation does not describe reserved capacity, so this would be new. |
| Placement | Wherever Cloudflare puts it. | The source's poller placed near the source with a [Durable Object location hint](https://developers.cloudflare.com/durable-objects/reference/data-location/), and delivery placed near the destination with [Workers placement](https://developers.cloudflare.com/workers/configuration/placement/). |
| Delivery | A shared delivery queue. | A queue per tier with higher [consumer concurrency](https://developers.cloudflare.com/queues/configuration/consumer-concurrency/). |
| Retention | 30 days of observations for replay. | Longer retention in [R2](https://developers.cloudflare.com/r2/), so a watch can be rewritten and replayed against a year of history. |

Most of this is configuration of products that exist. The metering does too: every run already writes its duration, tokens and outcome to [Workers Analytics Engine](https://developers.cloudflare.com/analytics/analytics-engine/), which is what a bill would be built from.

## Who pays

| Buyer | Sources or workflow | Proposed reason to pay |
|---|---|---|
| Event-driven finance | Filings, press releases, central bank statements, and public data releases | Detection within seconds, timestamps, and source evidence |
| Commerce | Competitor prices and supplier stock | Structured updates and permitted acquisition |
| Security and compliance | Advisories, disclosures, regulations, and terms | Reliable delivery, retention, and replay |
| Agent developers | Agents waiting for relevant external changes | Avoid repeated model work when no action is needed |

The finance use case concerns public news arriving over seconds.
Exchange-colocated, microsecond trading is outside the proposed scope.





## Rules that keep it trustworthy

Sites behind Cloudflare are Cloudflare's customers. The arrangement only works if they believe Cloudflare is on their side, so some things should be ruled out from the start:

| Rule | Product requirement |
|---|---|
| Site consent | Do not sell change notifications without the site's agreement |
| Equal treatment within a tier | Do not sell earlier position in the same delivery fan-out |
| Subscriber visibility | Show site owners subscribers and revenue, with account identity where available |
| Free default | Keep a conservative polling tier available without payment |

Tiers may check at different intervals. Equal priority within a tier doesn't mean every event will arrive at the same instant.

## What exists and what does not

| Category | Components to assess |
|---|---|
| Identity and access policy | Verified bots, Web Bot Auth, BotBase, managed `robots.txt`, AI Crawl Control |
| Execution and placement | Durable Object location hints, Workers placement, Queue consumer concurrency |
| Inference and measurement | Workers AI Batch API, Analytics Engine |
| Payment candidates | Monetization Gateway, x402, [Pay Per Crawl](https://developers.cloudflare.com/ai-crawl-control/features/pay-per-crawl/what-is-pay-per-crawl/) |

Availability, eligibility, and commercial terms must be checked before relying on these components.

**New work required:**

- Per-subscriber pricing and settlement for shared fetches.
- Site-approved push notifications for content changes.
- Site controls for access tiers and subscribers.
- Reserved model capacity and tier scheduling.

In this repository: shared sources that run at the fastest interval any watch asked for, and per-run metering. Tiers, payments, Web Bot Auth signing and multi-tenancy are not built.
