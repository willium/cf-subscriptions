# Prior art

Most of what Subscriptions does has been built before, in some cases twenty years ago. That history helps separate the familiar parts of the proposal from what is actually new.

**Summary:** the acquisition and distribution half is RSS/Atom, feed aggregators, and WebSub under different names. The pipeline half descends from Yahoo Pipes and page monitors. The part with no real ancestor is treating a subscription as a versioned, replayable program whose output starts durable work.

## The proposal, layer by layer

| Layer | Closest prior art | First seen | What is different here |
|---|---|---|---|
| Items with stable keys, fetched on a schedule | [RSS 2.0](https://www.rssboard.org/rss-specification), [Atom](https://www.rfc-editor.org/rfc/rfc4287) | 1999–2005 | Nothing. The prototype is a feed reader at this layer. |
| One fetch serving many subscribers | Google Reader, Feedly, FeedBurner, Superfeedr | 2005 | Sharing is proposed as a product with billing, not a side effect of hosting readers. |
| Publisher pushes instead of being polled | RSS `<cloud>`, PubSubHubbub, [WebSub](https://www.w3.org/TR/websub/), [Podping](https://github.com/Podcastindex-org/podping) | 2000–2021 | The signal could come from Cloudflare's position in front of the origin, with no publisher implementation. |
| A feed for a page that has none | changedetection.io, Visualping, [RSSHub](https://docs.rsshub.app/), [Firecrawl Monitor](https://www.firecrawl.dev/monitor) | 2000s | Browser scripts and schema extraction as sources; otherwise the same idea. |
| A standing search | Google Alerts, [Parallel Monitor](https://parallel.ai/products/monitor), [Exa Monitors](https://exa.ai/docs/websets/api/monitors/list-monitors) | 2003 | Nothing structural. |
| Sources → operators → output | Yahoo Pipes, IFTTT, Zapier, Huginn, [Pipedream](https://pipedream.com/) | 2007 | Model steps as predicates and extractors; runs, traces, replay, and evaluation. |
| Windowed stream processing and joins | Apache Flink, Arroyo, Materialize | 2010s | Subscriptions does not replace a stream engine. It acquires and extracts data upstream, and stops at keyed state. |
| Signed delivery with retries | [Standard Webhooks](https://www.standardwebhooks.com), [EventBridge Pipes](https://aws.amazon.com/eventbridge/pipes/) | 2010s | Nothing. The prototype adopts Standard Webhooks. |
| Waking an agent | [MCP Events](https://modelcontextprotocol.io/seps/3415-events-extension) | 2026 | Nothing. The prototype implements the extension. |

## Feeds: RSS and Atom

A feed is a list of items at one URL, each with a publisher-assigned identifier and a timestamp. A reader fetches the URL on a schedule and treats an unseen identifier as new. HTTP conditional requests make an unchanged fetch cheap.

That's `Source.rss` exactly. The prototype parses RSS 2.0, RSS 1.0, and Atom, keys each entry by `guid` or `id`, and sends `If-None-Match` and `If-Modified-Since` ([`parse.ts`](../packages/cf-subscriptions/src/runtime/parse.ts), [`poll.ts`](../packages/cf-subscriptions/src/runtime/poll.ts)). `Source.api` with `items` and `key` is the same model applied to JSON.

Feeds also standardized things the prototype does not use yet:

| Feed feature | Purpose | Prototype |
|---|---|---|
| RSS `<ttl>`, `<skipHours>`, `<skipDays>` | Publisher states how often to check | Not read; the subscriber's `every` decides |
| `rel="hub"` link | Publisher names a push hub | Not read; every feed is polled |
| [RFC 5005](https://www.rfc-editor.org/rfc/rfc5005) paging and archives | Fetch history beyond the current window | Not read |
| [JSON Feed](https://www.jsonfeed.org/) | The same model in JSON | Not parsed |

Three limits of feeds help explain why this project exists:

- **The publisher must emit one.** Most pages, portals, and search results have no feed.
- **Every subscriber gets the same items.** Relevance is the reader's problem.
- **Nothing is guaranteed.** There is no delivery record, retry, or replay.

## Push: rssCloud, PubSubHubbub, WebSub, Podping

Polling wastes requests and adds latency, so push was added to feeds early. RSS 2.0 has a `<cloud>` element. PubSubHubbub (2009) added a hub between publishers and subscribers and became the W3C WebSub Recommendation in 2018.

The proposal's phase 4 and the MCP Events webhook mode the prototype already implements both have the WebSub shape:

| WebSub | MCP Events webhook mode ([`mcp.ts`](../packages/cf-subscriptions/src/runtime/mcp.ts)) | Proposed publisher-native push |
|---|---|---|
| Hub between publisher and subscribers | The Worker | Cloudflare |
| Subscriber registers a callback | `events/subscribe` | A destination |
| Hub verifies the callback with `hub.challenge` | Signed verification challenge | Not designed |
| `hub.lease_seconds`, renewed by the subscriber | TTL with `refreshBefore` | Not designed |
| `X-Hub-Signature` HMAC on delivery | Standard Webhooks signature | Signed delivery |
| Publisher pings the hub on change | Not applicable | "Authoritative publisher push" |

Three facts about how push turned out:

- **It works where a large host adopts it.** YouTube still delivers channel updates through [PubSubHubbub](https://developers.google.com/youtube/v3/guides/push_notifications). WordPress.com added rssCloud and PubSubHubbub in 2009–2010. Individual publishers rarely did.
- **Hubs concentrated.** Most WebSub feeds point at Google's hub or Superfeedr.
- **Subscribers kept polling.** A missed ping is silent, so careful subscribers poll as a fallback. Push reduced latency more than it reduced requests.

Podping (2021) shows how hosting companies can reduce polling. Podcast apps were polling millions of feeds, and WebSub requires every subscriber to run a server to receive callbacks. The Podcast Index had hosting companies announce feed updates to a shared public ledger. A few hosts publish most podcasts, so each host could add support for many publishers at once.

### Braid-HTTP

[Braid-HTTP](https://datatracker.ietf.org/doc/draft-toomim-httpbis-braid-http/) is an experimental proposal to keep copies of a resource in sync over HTTP. Michael Toomim submitted the [subscriptions draft](https://datatracker.ietf.org/doc/draft-toomim-httpbis-braid-subscriptions/) as an individual. The [IETF HTTP Working Group](https://datatracker.ietf.org/wg/httpbis/documents/) has not adopted it.

Braid contributors built a [prototype](https://github.com/braid-org/cdn-polyfills) with a Cloudflare Worker and a Durable Object. Readers of the same public page share one stream from the publisher. The publisher's server must support Braid-HTTP. The `cf-subscriptions` prototype does not implement it.

## Shared polling: aggregators

The business-model document's central number is 100 subscribers polling every 5 minutes becoming 288 requests a day instead of 28,800. Hosted feed readers have worked this way since 2005: Google Reader fetched a feed once, however many people subscribed.

Subscriber visibility also has a precedent. In 2007 Google Reader's crawler began reporting each feed's subscriber count [in its User-Agent](https://developers.google.com/search/blog/2007/02/tips-on-using-feeds-and-information-on):

```
Feedfetcher-Google; (+http://www.google.com/feedfetcher.html; 4 subscribers; feed-id=1794595805790851116)
```

Other aggregators copied the convention. Publishers got a number in their logs and nothing else: no identity, no control over cadence, and no payment. FeedBurner offered more by hosting the feed itself.

Shared polling has been technically feasible for years. What's missing is a commercial relationship around it.

## Pages without feeds, and standing searches

Turning a page into a feed is an old category:

| Approach | Examples |
|---|---|
| Diff a page or a selector on a schedule | changedetection.io, Visualping, Distill |
| Per-site scrapers that emit RSS | RSSHub, RSS-Bridge |
| A standing search query | Google Alerts (delivers by email or RSS) |
| Managed monitoring with model-based relevance | Firecrawl Monitor, Parallel Monitor, Exa Monitors |

The last row is the direct competition for phase 1. Those products already schedule a query or a crawl, decide relevance with a model, and deliver to a webhook. `Source.web`, `Source.browser`, and `Source.search` are not a new idea; the claim has to be that they are better integrated and cheaper to run on Cloudflare.

## Pipelines: Yahoo Pipes and its descendants

[Yahoo Pipes](https://en.wikipedia.org/wiki/Yahoo_Pipes) (2007–2015) could merge feeds, filter and transform items with operators, and publish the result as a new feed. `Stream.mergeAll([...]).pipe(...)` follows the same model. IFTTT, Zapier, Huginn, and Pipedream carried it forward, using polled sources as triggers and actions as destinations.

Three things in the prototype have no equivalent in that line:

- **Model steps.** Pipes filtered with regular expressions. Clef and Clairic make "is this credible and about us?" a filter and typed extraction a map.
- **Durable runs.** Every observation produces a run with a per-step trace, stable identifiers, and retries from recorded outputs.
- **Replay and evaluation.** A new version of a subscription can be run against retained observations, compared with what the live version emitted, and scored against labels, with nothing delivered.

## Why feeds lost, and whether it applies

Feeds didn't decline because the technology fell short. The formats were standard, the hub was free, and the readers worked well.

- **Publishers had no reason to push.** A feed removes ads, analytics, and the audience relationship. Full-text feeds were republished by scrapers. Many publishers truncated their feeds, then dropped them.
- **Platforms withdrew.** Twitter's feeds ended with API v1 in 2013. Platform content was never feed-shaped again.
- **The hub was a single point of failure.** Google Reader closed in 2013 and took the largest shared reader with it.

Feeds survived where the publisher *wants* machine redistribution: podcasts, YouTube channels, blogs, changelogs, security advisories, government data. The examples in this repository are mostly of that kind, which is encouraging and also means feeds already serve them.

| | What is different now | What is not |
|---|---|---|
| Publisher effort | Cloudflare already sees cache purges and origin responses. [Crawler Hints](https://developers.cloudflare.com/cache/how-to/crawler-hints/) turns those into change signals for opted-in sites with no publisher code. | The publisher still has to opt in. |
| Publisher incentive | Payment per subscriber, through the same controls as AI Crawl Control. | A publisher that earns from visits has the same reason to refuse. Untested. |
| Demand | The reader is an agent or program that needs typed, relevant events, not a person with a reader app. | Demand was never the problem for feeds either. |
| Coverage | Extraction makes pages without feeds subscribable. | That is acquisition without consent, which the business model rules out for publishers who say no. |
| Concentration | Cloudflare fronts a large share of origins. | A single hub is what failed in 2013. |

## What this changes in the proposal

**Claims to restate.**

- The README lists "a two-sided publisher network" as a differentiator. The network is the oldest idea here. The differentiator is narrower: change signals without publisher work, plus settlement.
- "Making a publisher's information subscribable in the same way HTTP made it addressable" is the RSS pitch. It needs "…for publishers who never emitted a feed" to be a new claim.
- The competitive landscape should name WebSub, page monitors, and Pipes-style tools alongside EventBridge and Pipedream.

**Standards to adopt before inventing.**

| Change | Effect |
|---|---|
| Honor `rel="hub"` in `Source.rss` | Push from existing hubs today, with polling as the fallback |
| Read `<ttl>` and `skipHours` | A publisher-stated cadence, which the business model already promises to respect |
| Parse JSON Feed | Small; completes feed coverage |
| Serve each subscription's events as Atom or JSON Feed | Any existing reader can consume a subscription |
| Accept WebSub publish pings in phase 4 | Publishers with existing tooling need nothing new |

`Publisher.connect` is not covered by any of these. It's acknowledged ingest from a process behind NAT, which WebSub doesn't address.

**Where the argument should rest.**

1. A subscription is a versioned program with traces, replay, and evaluation.
2. Its output starts durable work, with identifiers that make repeated delivery safe.
3. Cloudflare can produce change signals for origins it fronts without those origins writing code.

Points 1 and 2 are implemented and tested here. Point 3 is the only part of the publisher proposal that feeds never offered, and it isn't built yet.

[Business model](business-model.md) · [Architecture](architecture.md) · [Overview](../README.md)
