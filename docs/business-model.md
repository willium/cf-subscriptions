# Paying for speed

The free version of Watches polls politely, shares each fetch between everyone watching the same source, and delivers within minutes. That is enough for most uses. This document is about the rest: the customers for whom a minute is too long, what they could pay for, and how site owners could be paid too.

None of it is built. It describes how a first-class Watches could pay for itself, using Cloudflare products that exist today and saying where something new would be needed.

## Where the time goes

Hardware barely matters to how fast a watch is. Three things do:

1. **How often a source is checked.** A source checked every 30 seconds is on average 15 seconds late. This outweighs everything else combined.
2. **Where the poller runs.** A poller next to the source's server saves tens of milliseconds a fetch, and one next to the destination saves them again on delivery.
3. **Model steps.** A [Clef](https://developers.cloudflare.com/workers-ai/models/clef/) or [Clairic](https://developers.cloudflare.com/workers-ai/models/clairic/) call takes hundreds of milliseconds, more when capacity is short.

So speed is something you sell by checking more often, running closer, and reserving capacity, not by running on faster machines.

## Site owners set the price for checking more often

Anyone who wants to know about a change within a second already has a way to find out: they write a script that requests the page every second. A site with ten such watchers serves ten requests a second and earns nothing from them. The site would rather Cloudflare fetched once, told all ten, and charged each of them.

That is the arrangement Watches could offer. A site behind Cloudflare decides how it can be watched, path by path, in a setting next to its [managed robots.txt](https://developers.cloudflare.com/bots/additional-configurations/managed-robots-txt/) and [AI Crawl Control](https://developers.cloudflare.com/ai-crawl-control/):

| Site's choice | What watchers get |
|---|---|
| Not watchable | Nothing. Watches honours it like any other `robots.txt` directive. |
| Free | Checks at the site's chosen interval, say once a minute, at no charge. |
| Priced tiers | Faster checks for a price the site sets: every 10 seconds for one price, every second for more. |
| Push | Notice of a change as soon as Cloudflare serves the new version, for the highest price. Only available to sites behind Cloudflare, and only if they opt in. |

Every fetch comes from one verified client, signed with [Web Bot Auth](https://developers.cloudflare.com/bots/reference/bot-verification/web-bot-auth/), so the site can see exactly who is watching and at what tier. Cloudflare is experimenting with passing the end user through in a `Forwarded` header ([Verified bots](https://developers.cloudflare.com/bots/concepts/bot/verified-bots/)), which would let a site see and price each account, not just Watches as a whole.

### Pricing per subscriber, not per request

[Monetization Gateway](https://developers.cloudflare.com/monetization-gateway/) already lets a site charge for requests through [x402](https://developers.cloudflare.com/agents/tools/payments/x402/), and its rules can charge only [verified bots](https://developers.cloudflare.com/bots/botbase/). Per-request pricing already makes speed cost more. At the minimum price of $0.001 a request, checking every minute costs $1.44 a day and checking every second costs $86.40.

But per-request pricing breaks once fetches are shared. If one fetch serves a hundred subscribers, the site is paid for one request and a hundred watchers get the result. That is good for the watchers and bad for the site.

A managed Watches therefore needs a price per subscriber per tier. Cloudflare fetches once, charges each subscriber the site's price, and pays the site. The site gets a hundred times the revenue for one request's load. That is a new primitive on top of Monetization Gateway, a subscription to a resource sold through a verified intermediary, but it can use the same payment rail and the same dashboard.

### Sites that say no, and sites that cannot answer

Some sites will not want to be watched at any price, and Watches should simply not watch them. Someone determined to watch them anyway can write their own script, and Watches makes no attempt to compete with that. It aims to be the fastest watcher a site has agreed to, not the fastest watcher there is.

Many valuable sources are not behind Cloudflare, or belong to someone who will never configure a price: a government statistics office, a regulator, a central bank. For those, Watches has nothing to sell on the site's behalf, and it has no right to sell one-second checks either. They get the polite default: conditional requests, an interval within what a [verified bot](https://developers.cloudflare.com/bots/concepts/bot/verified-bots/) may do, and `robots.txt`. A customer can still pay for the rest of the pipeline, which is the next section.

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

**Event-driven finance.** Not high-frequency trading. That works in microseconds, from servers inside exchanges' own data centres, reading licensed market data feeds, and nothing that fetches web pages over HTTP can take part. The market is firms that trade on news in seconds: securities filings, press releases, investor-relations pages, central bank statements, government data releases. They already pay a great deal for machine-readable news feeds. Seconds instead of minutes, with a record of when each thing was seen and where it came from, is worth money to them. They are also the customers most likely to pay a site's push price, which is what makes the site's side of the arrangement worth setting up.

**Commerce.** Prices and stock levels on competitors' and suppliers' pages. Cloudflare's own bot classification calls this Data Collection, and it is exactly the traffic sites would rather charge for than block.

**Security and compliance.** Advisories, vulnerability disclosures, regulatory changes and terms of service. Speed matters less here than never missing anything, so these customers pay for retention, replay and reliable delivery more than for speed.

**Agents.** Each agent that waits on a watch, instead of polling for itself, is an agent that only uses Workers AI when there is something to do. That is cheaper for the customer, and the work it does when woken is still Workers AI usage.

## Rules that keep it trustworthy

Sites behind Cloudflare are Cloudflare's customers. The arrangement only works if they believe Cloudflare is on their side, so some things should be ruled out from the start:

- **No push without consent.** Cloudflare sees a site's content change as it serves it. Using that to sell early notice to third parties without the site's agreement would be the fastest way to lose site owners' trust, and the idea with it.
- **Everyone on a tier hears at the same time.** Tiers differ in how often a source is checked, which the site chose to sell. Within a tier, Cloudflare delivers to every subscriber at once and never sells a place earlier in the fan-out. Selling that would amount to front-running.
- **The site sees who is buying.** Subscribers and revenue appear in the site's dashboard, per account where the end user is forwarded.
- **The polite default stays free.** Being able to know when something changes, within minutes, should not depend on paying anyone.

## What exists and what does not

Exists today: verified bots, Web Bot Auth, BotBase, managed `robots.txt`, AI Crawl Control, Durable Object location hints, Workers placement, Queues consumer concurrency, the Workers AI Batch API and Workers Analytics Engine. Monetization Gateway and [Pay Per Crawl](https://developers.cloudflare.com/ai-crawl-control/features/pay-per-crawl/what-is-pay-per-crawl/) are both in closed beta, and Monetization Gateway requires buyers and sellers to be in the United States.

Would be new: per-subscriber pricing for shared fetches, push notification of changes on sites behind Cloudflare, a site-side setting for watch tiers, and reserved Workers AI capacity.

In this repository: shared sources that run at the fastest interval any watch asked for, and per-run metering. Tiers, payments, Web Bot Auth signing and multi-tenancy are not built.
