# Cloudflare Subscriptions (`cf-subscriptions`)

A working prototype and product proposal: **make the world outside a program a native input to its execution.**

Cloudflare already makes it easy to run code in response to an HTTP request or a queue message. Subscriptions sit one step earlier. They watch external and internal sources, evaluate changes, and extract structured data so work starts only when something material happens.

```
Sources → Observations → Subscriptions → Events → Destinations
```

An agent or application should spend nothing on reasoning until there is something to reason about. Then it should get to work.

## Reading paths

| Topic | Where to look |
|---|---|
| Interactive architecture walkthrough | [Walkthrough](https://willium.github.io/cf-subscriptions/) ([source](docs/index.html)) |
| Stack placement & extending Queues Event Subscriptions | [Where it sits in the stack](#where-it-sits-in-the-stack) |
| Data infrastructure, competitive landscape & phases | [Why this belongs in Cloudflare](#why-this-belongs-in-cloudflare) |
| Code, plans, and templates | [A subscription in code](#a-subscription-in-code) and [a subscription as data](#a-subscription-as-data) |
| Names in the walkthrough and in the prototype | [The proposed binding](#the-proposed-binding) |
| Browser and search acquisition | [Observing what has no API](#observing-what-has-no-api) |
| Security investigation | [Security example](examples/security/README.md) |
| Corroborated news and action | [Prediction market example](examples/prediction-market/README.md) |
| Pages and authenticated portals | [No-API example](examples/no-api/README.md) |
| Subscribing to a stream on a machine you own (`x.com` notifications) | [Local X stream example](examples/local-x-stream/README.md) |
| Runtime ownership and code map | [Architecture](docs/architecture.md) |
| Shared observation, publisher monetization & buyers | [Business model](docs/business-model.md) |
| RSS, WebSub, Yahoo Pipes, and what is actually new | [Prior art](docs/prior-art.md) |
| Detailed API examples and configuration | [Library reference](packages/cf-subscriptions/README.md) |

The library, `cf-subscriptions`, runs the prototype in one Worker.
The [component map](#how-it-runs-on-cloudflare) shows how it uses Cloudflare products.

**Scope:** one account and one API token. Live deployment remains unverified.
Managed-service capabilities (multi-account sharing, internal event unification, D1 CDC, publisher-native push) are proposals; see [verification status](#what-is-and-is-not-verified).

## Where it sits in the stack

**Subscriptions sit upstream of execution.** They determine when computation should happen and what inputs it should receive.

| Primitive | Responsibility |
|---|---|
| Workers | Execute code |
| Durable Objects | Maintain state and coordinate |
| Queues | Deliver messages |
| Workflows | Reliably complete work |
| Sandboxes | Execute arbitrary software |
| **Subscriptions** | **Observe conditions and initiate work** |

A queue needs an event producer. A workflow needs something to start it. A subscription watches the source and produces the event itself.

### Extending Queues Event Subscriptions to the rest of the internet

Cloudflare already has [Queues Event Subscriptions](https://developers.cloudflare.com/queues/event-subscriptions/) for internal Cloudflare infrastructure events (such as R2 notifications, Worker deployments, and Workflow lifecycle events). There is an important distinction between **subscribing to events that already exist** and **producing events from things that aren't event-driven**. Both should be supported under one unified lifecycle, with the second as the more differentiated capability:

| Capability | Existing Event Subscriptions | Proposed Subscriptions |
|---|---|---|
| Cloudflare infrastructure events | Yes | Yes |
| External websites & APIs | No general-purpose support | Yes |
| Browser automation | Crawl lifecycle events | Programmable observation |
| External feeds & firehoses | Custom integration | Managed connectors |
| Stateful change detection | Consumer implements it | Managed |
| Semantic filtering (Clef) | Consumer implements it | Built in |
| Typed extraction (Clairic) | Consumer implements it | Built in |
| Shared observation across accounts | Not documented | Proposed |
| Publisher-controlled subscriptions | Not documented | Proposed |

The opportunity is not inventing pub/sub—it is **extending the event-driven cloud to include the rest of the internet**, making a publisher's information subscribable in the same way HTTP made it addressable.

### Relation to Basin Pipelines (Arroyo)

[Basin Pipelines](https://developers.cloudflare.com/basin-pipelines/) uses Arroyo. Arroyo is a stream-processing engine with SQL, time windows, joins, watermarks, and checkpoints. Open-source Arroyo can poll an HTTP endpoint and call a webhook, which covers a basic `poll → filter → deliver` loop.

Subscriptions and Arroyo have different jobs:

- **Subscriptions make sources observable.** They handle browser checks, web search, semantic filtering (Clef), typed extraction (Clairic), shared polling, publisher push, and an API for agents. Idle subscriptions cost nothing between events.
- **Arroyo correlates events over time.** A rule on one event or a small keyed state runs in a Worker and a Durable Object. A rule that combines events across a time window or across sources—for example, *two pollsters publish a poll for the same race within 30 minutes*—could run on Arroyo.

## Why this belongs in Cloudflare

### A macro over existing infrastructure

Instead of every developer (or coding agent) deploying and maintaining a polling Worker, cron/alarms, browser automation, observation persistence, change detection, rate-limit backoff, decision models, typed extraction, and signed event delivery, a subscription packages all nine responsibilities into a single durable resource.

Almost every individual component already exists on Cloudflare:

| Cloudflare product | Role in Subscriptions |
|---|---|
| **Browser Run** | Execute browser procedures, scrape pages, render dynamic content, acquire structured results |
| **Workers / Dynamic Workers** | Execute user-defined acquisition and transformation code |
| **Durable Objects** | Maintain source state, cursors, schedules, coordination, and backoff |
| **D1** | Store subscription definitions, permissions, configuration, and indexes |
| **R2** | Retain observations, snapshots, and evidence |
| **Clef** | Evaluate semantic conditions |
| **Clairic** | Extract typed parameters |
| **Queues** | Dispatch matching events with retries |
| **K2** | Retain event history for replay and independent consumption |
| **Workflows** | Perform durable multistep reactions (and replay) |
| **Sandboxes** | Execute arbitrary software when a reaction requires it |

A subscription has one lifecycle. The dashboard shows what it’s doing, and the API and MCP let callers provision it.

### Data infrastructure and adjacent gaps

| Event | Today on Cloudflare | Opportunity |
|---|---|---|
| New Parquet file in R2 | Yes ([R2 event notifications](https://developers.cloudflare.com/r2/buckets/event-notifications/)) | Compose directly with Subscriptions |
| Worker deployment or Workflow completes | Yes ([Queues Event Subscriptions](https://developers.cloudflare.com/queues/event-subscriptions/)) | Unified under the same subscription interface |
| Row inserted/updated in D1 | No native CDC stream to queues | Expose committed database mutations as events |
| Analytical retention & windowed correlation | [Basin Pipelines](https://developers.cloudflare.com/basin-pipelines/) & [Basin SQL](https://developers.cloudflare.com/basin-sql/) | Store observations in Basin. Run time windows and cross-source joins on Arroyo while Subscriptions handles acquisition and extraction. |
| External website, search, or portal changes | Requires custom monitoring | Managed programmable observation (built in this prototype) |

### Competitive landscape & differentiated bet

Managed web monitoring already exists (e.g., [Firecrawl Monitor](https://www.firecrawl.dev/monitor)), alongside event routing ([Amazon EventBridge Pipes](https://aws.amazon.com/eventbridge/pipes/)), managed polling connectors ([Pipedream](https://pipedream.com/)), and database CDC (Supabase Realtime). The differentiated Cloudflare bet combines three things:

1. **Arbitrary programmable observation**, not just web crawling.
2. **Native integration** with Cloudflare's event, AI (Clef/Clairic), storage (R2/D1/Basin), and execution (Workers/Workflows/Agents/Sandboxes) infrastructure.
3. **A two-sided publisher network** that can replace repeated polling with shared observation and authorized push.

### Shared observation and publisher-native subscriptions

Suppose 100 subscribers check the same public page every five minutes. Each gets the same content.

- If each subscriber checks the page separately, the publisher receives **28,800 requests a day**.
- If Cloudflare checks once every five minutes for all 100 subscribers, the publisher receives **288 requests a day**.

Cloudflare already uses [Crawler Hints](https://developers.cloudflare.com/cache/advanced-configuration/crawler-hints/) to tell search engines when a page has likely changed.

If a publisher sends updates directly, Cloudflare could stop polling. Subscribers would keep their rules and destinations. The experimental [Braid-HTTP proposal](docs/prior-art.md#braid-http) describes one way to share an update stream.

| Proposed property | Building blocks | What remains to establish |
|---|---|---|
| Identified subscriber | [Web Bot Auth](https://developers.cloudflare.com/bots/reference/bot-verification/web-bot-auth/), [BotBase](https://developers.cloudflare.com/bots/botbase/), [verified bots](https://developers.cloudflare.com/bots/concepts/bot/verified-bots/) | Registration and per-subscriber attribution for an intermediary |
| Controlled acquisition | Crawl directives, `robots.txt`, per-site rate limits | Managed policy enforcement; the prototype already uses conditional requests and backoff |
| Lower origin load & push | Shared fetches, cache/purge signals, Crawler Hints | Publisher opt-in, provenance, and freshness guarantees |
| Tiered & paid access | [Monetization Gateway](https://developers.cloudflare.com/monetization-gateway/), [x402](https://developers.cloudflare.com/agents/tools/payments/x402/) | Per-subscriber billing and settlement for shared fetches |

See [Business model](docs/business-model.md) for the publisher-side economics, access tiers, and open questions.

### Proposed phases

1. **Managed external subscriptions** *(explored in this prototype)* — programmable checks, browser automation, web search, scheduling, change detection, Clef/Clairic, replay, and delivery to queues, workers, workflows, or agents.
2. **Native compute and resource integration** — first-class bindings, unified internal Cloudflare events, agent provisioning (API/MCP), and exploring D1 CDC.
3. **Shared observation** — reuse compatible public observations across subscriptions and accounts, coordinating cadence, freshness, and evidence retention.
4. **Publisher-native subscriptions** — authoritative publisher push, permissions, provenance, and optional paid tiers.

### Product boundaries in this prototype

- Sources are generic: pages, feeds, APIs, search, browsers, streams served over a WebSocket, email, and webhooks.
- External publishers write anything the runtime cannot acquire itself to a named stream (`Source.custom`).
- The prototype does not wrap services such as X, Gmail, or Slack.
- Effect is the code interface; any HTTP client can create a JSON plan.
- Subscriptions owns observation, filtering, extraction, and delivery. The receiving agent, workflow, or application owns subsequent actions.

## The whole Worker

```ts
import { Subscriptions } from "cf-subscriptions/worker";
import security from "./subscriptions/security";

export default Subscriptions.worker({ subscriptions: [security] });
export { ReplayWorkflow, SourceObject, SubscriptionObject } from "cf-subscriptions/worker";
```

| Worker handler | Responsibility |
|---|---|
| `fetch` | Management API, MCP Events (`/mcp`), dashboard, and webhook ingestion |
| `queue` | Observation processing and delivery retries |
| `email` | Email ingestion |
| `scheduled` | Registration, repair, and maintenance |

## A subscription in code

A subscription is an [Effect](https://effect.website) `Stream` from sources to whatever it emits. Sources are real streams, steps are ordinary stream operators, and model steps are functions you pass to `Stream.mapEffect` and `Stream.filterEffect`.

```ts
export default Subscription.define("software-security", {
  stream: Stream.mergeAll([
    Source.api({ url: "https://api.github.com/advisories?ecosystem=npm", items: "", key: "ghsa_id", every: "10 minutes" }),
    Source.rss({ urls: ["https://seclists.org/rss/oss-sec.rss"], every: "5 minutes" }),
    Source.web({ url: "https://openssl-library.org/news/vulnerabilities/index.html", match: { selector: "main" } }),
    Source.email({ inbox: "security@example.com", match: { from: ["oss-security@lists.openwall.com"] } }),
    Source.webhook({ name: "github", verify: { scheme: "github", secret: "GITHUB_WEBHOOK_SECRET" } }),
  ], { concurrency: "unbounded" }).pipe(
    Subscription.persist({ retention: "30 days" }),
    Subscription.deduplicate({ semantic: true }),                                      // Vectorize
    Stream.mapEffect(Clairic.extract(Vulnerability)),                                  // Workers AI: typed extraction
    Stream.filterEffect(Subscription.step("affects-us", affectsOurDependencies)),      // your own code
    Stream.filterEffect(Clef.matches("Is this credible and worth investigating now?")), // Workers AI: a decision
  ),

  destinations: [
    Destination.agent({ binding: "SecurityAgent", name: "security-agent", prompt: "Investigate our exposure. Do not merge or deploy." }),
  ],
});
```

The full version is in [`examples/security`](examples/security/src/subscriptions/security.ts).

## A subscription as data

Applications and persistent agents that create subscriptions dynamically cannot deploy code each time. The same subscription can be written as a JSON plan and created through the API with no deployment.

```ts
const plan = pipe(
  Plan.from(
    Source.web({ url: candidatePressPage, every: "30 seconds" }),
    Source.rss({ url: localNewsFeed }),
    Source.email({ inbox: "press@example.com", match: { from: campaignPressAddresses } }),
  ),
  Plan.deduplicate(),
  Plan.extract(CampaignUpdate, Extract.model("clairic")),
  Plan.filter(Decide.model("clef", { question: "Does this announce a change to the candidate's schedule?", threshold: 0.9 })),
);

const sub = yield* Subscriptions.create({ name: "candidate-announcements", plan });
yield* Subscriptions.addDestination(sub.id, Destination.webhook(newsroomEndpoint));
```

A plan and a code-defined subscription compile to the same stream and run on the same runtime. Where a code-defined subscription would call a function, a plan names one of three things:

| Kind | In a plan | Runs |
|---|---|---|
| Managed | `Plan.extract`, `Plan.filter`, `Plan.deduplicate`, `Plan.generate`, `Plan.changed`, `Plan.count` | In the Worker, from data |
| Registered | `Plan.map(Operator.named("word-count"))` | A function you passed to `Subscriptions.worker({ operators })` |
| Remote | `Plan.map(Operator.remote("https://..."))` | Your HTTP endpoint, called with a signed request |

**Templates** combine the two: code deployed once, instantiated with data as often as you like.

```ts
export const topicMonitor = Subscription.template("topic-monitor", {
  input: Schema.Struct({ pages: Schema.Array(Schema.String), question: Schema.String }),
  build: (config) => Source.web({ urls: config.pages }).pipe(Stream.filterEffect(Clef.matches(config.question))),
});

yield* Subscriptions.instantiate("topic-monitor", { pages: [pricingPage], question: "Does this announce a price change?" });
```

## The proposed binding

The [walkthrough](https://willium.github.io/cf-subscriptions/#workers-binding) shows a proposed Workers binding, `env.SUBSCRIPTIONS.create()`. The binding is not built. The binding and the prototype use the same names:

- A subscription reads `sources`. Each source is a `Source.*` call with one options object.
- A subscription applies `steps`.
- A subscription sends each event to `destinations`. Each destination is a `Destination.*` call.
- A publisher is the party that owns the content. `Publisher.connect` is the client that a publisher uses to write to a stream.

| Proposed design | Prototype | Status |
|---|---|---|
| `env.SUBSCRIPTIONS.create({ name, sources, steps, destinations })` | `Subscriptions.create({ name, plan })`, then `Subscriptions.addDestination` | The HTTP client is built. The binding is proposed. |
| `sources: [Source.rss(...), Source.api(...)]` | `Plan.from(Source.rss(...), Source.api(...))` | Built |
| `Source.site({ pattern })` | No equivalent | Proposed. A site on Cloudflare pushes each change. |
| `Source.partner({ pattern, tier })` | No equivalent | Proposed. A partner API pushes signed changes. |
| `Step.match` | `match` on each source | Built |
| `Step.deduplicate`, `Step.extract`, `Step.filter`, `Step.count` | `Plan.deduplicate`, `Plan.extract`, `Plan.filter`, `Plan.count` | Built |
| `Destination.agent`, `Destination.workflow`, `Destination.webhook` | The same calls | Built |
| `Destination.mcp`, `Destination.stream` | No destination is necessary. `POST /mcp` and `Subscriptions.events` read each subscription. | Built without a destination |
| `replay` in `create` | `Subscriptions.replay`, as a separate call | Built. A replay delivers nothing. |

`Source.web` and `Source.site` are different sources:

- `Source.web({ url })` is one page. Cloudflare fetches the page on a schedule and compares the text.
- `Source.site({ pattern })` is a set of paths on a site that uses Cloudflare. The site pushes each change, and Cloudflare does not poll.

## Observing what has no API

Two Cloudflare products cover most of what a feed reader can't read. Each is a polled source like any other, with a cursor, backoff, and shared polling.

**A search becomes a subscription.** `Source.search` puts a query to Cloudflare's [Web Search API](https://developers.cloudflare.com/web-search/) (Exa, Linkup or Ceramic, through AI Gateway) on a schedule. A result that was not there before is an observation. The API answers one query once; Subscriptions makes it standing.

```ts
Source.search({ queries: ['"Acme Cloud" launches', '"Acme Cloud" outage'], provider: "exa", every: "1 hour" })
```

**Browser Run produces structured items.** `Source.browser` supports two methods:

| Method | Use | Execution |
|---|---|---|
| `extract` | Read a rendered page into a schema | Browser Run [`json` Quick Action](https://developers.cloudflare.com/browser-run/quick-actions/json-endpoint/) |
| `script` | Sign in, select options, click, and return JSON | Puppeteer through the browser binding's `script()` method |

Scripts travel as source text. A runtime-created plan can therefore contain a browser script without a Worker deployment.

```ts
Source.browser({
  url: "https://acme.example.com/changelog",
  extract: { prompt: "List every release on this changelog.", schema: Changelog },
  items: "releases", key: "version", compare: ["version", "date"],
})

Source.browser({
  script: readOpenOrders,                          // async ({ page, secrets }) => [...rows]
  secrets: ["PORTAL_EMAIL", "PORTAL_PASSWORD"],    // read from the Worker when it runs, never stored
  items: "", key: "order", compare: ["status", "eta"], every: "30 minutes",
})
```

`compare` names the fields that decide whether an item changed, because a model's wording drifts between reads and a price does not. [`examples/no-api`](examples/no-api) has a competitor's news and changelog, its pricing page behind two clicks, and a supplier portal behind a login.

What a managed version could add here is what a library cannot: a search source shared between every account asking the same question, and browser sources whose sessions [Web Bot Auth](https://developers.cloudflare.com/bots/reference/bot-verification/web-bot-auth/) identifies to the sites they read.

## Models

Model steps are typed wrappers over the [Workers AI binding](https://developers.cloudflare.com/workers-ai/configuration/bindings/). A subscription is meant to narrow as it goes, so that the expensive steps see very little:

1. **Deterministic filters.** `Subscription.where`, source `match` conditions, your own functions. No model.
2. **[Clef](https://developers.cloudflare.com/workers-ai/models/clef/) and [Clef-flash](https://developers.cloudflare.com/workers-ai/models/clef-flash/)** for decisions, **[Clairic](https://developers.cloudflare.com/workers-ai/models/clairic/)** for extraction. Probabilities and typed values, not generated text. Clairic's answers are validated against your Effect Schema, and a field it could not find is reported as invalid, not guessed.
3. **`Llm.extract`, `Llm.matches`, `Llm.generate`** for the few items that need reasoning: any [Workers AI text model](https://developers.cloudflare.com/workers-ai/models/), through [AI Gateway](https://developers.cloudflare.com/ai-gateway/) if you set `SUBSCRIPTIONS_AI_GATEWAY`.
4. **An agent**, as a destination, for the fewer still that need work done.

Content from the outside world is always passed as data. LLM steps put instructions in the system message and the observation in the user message; agent destinations pass the prompt and the event as separate arguments.

## Destinations

A destination can be an existing Cloudflare product or an HTTP endpoint. Subscriptions handles delivery, keeps a record, and retries failures. What happens next is up to the receiver.

| Destination | Delivers by |
|---|---|
| `Destination.webhook(url)` | Signed HTTP POST ([Standard Webhooks](https://www.standardwebhooks.com) headers) |
| `Destination.queue({ binding })` | A message on a [Cloudflare Queue](https://developers.cloudflare.com/queues/) |
| `Destination.workflow({ binding })` | A new [Workflow](https://developers.cloudflare.com/workflows/) instance, with the event id as the instance id |
| `Destination.agent({ binding, name, prompt })` | An [RPC call](https://developers.cloudflare.com/durable-objects/best-practices/create-durable-object-stubs-and-send-requests/) to an [agent's](https://developers.cloudflare.com/agents/) Durable Object |
| `Destination.service({ binding })` | An RPC call over a [service binding](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/) |
| `onEvent` on a code-defined subscription | Your own function, retried like any other destination |

### Waking a durable agent

Subscriptions can wake an existing agent. The agent needs just one additional method. This example uses a [Pi Durable harness](https://developers.cloudflare.com/agents/harnesses/pi/):

```ts
export class SecurityAgent extends DurableObject<Env> {
  // ...Pi harness set up as in the Cloudflare docs...

  async onSubscriptionEvent(event: SubscriptionEvent<Vulnerability>, { prompt }: { prompt?: string }) {
    return this.harness.submit(`${prompt}\n\n<event>\n${JSON.stringify(event.data)}\n</event>`, {
      operationId: event.id,
      entry: { kind: "subscription.event", data: { eventId: event.id, observationIds: [...event.observationIds] } },
    });
  }
}
```

The handoff separates delivery from execution:

1. `submit` durably stores the input and returns a receipt before model execution.
2. Subscriptions records the delivery as complete.
3. Pi runs the task and manages recovery after eviction or deployment.

The event ID is the operation ID. A repeated delivery returns the same receipt instead of starting another investigation.
See [`examples/security/src/agent.ts`](examples/security/src/agent.ts). Live integration remains unverified.

### Waking any harness over MCP Events

For harnesses outside the Worker—remote cloud agents, container sessions, or local CLIs behind NAT—the Worker exposes an [MCP Events](https://modelcontextprotocol.io/extensions/events/overview) (`io.modelcontextprotocol/events`, SEP-3415) endpoint at `POST /mcp` using the same bearer token:

| Method | Mode | Role |
|---|---|---|
| `server/discover` / `initialize` | — | Advertises `io.modelcontextprotocol/events` (`2026-07-28`) |
| `events/list` | Discovery | Lists active subscriptions and templates (with Effect schemas serialized as `inputSchema` / `payloadSchema`) |
| `events/subscribe` / `events/unsubscribe` | Webhook | Verifies the callback with a signed challenge, delivers signed occurrences (`X-MCP-Subscription-Id` + Standard Webhooks headers) with queue retries, and enforces TTL (`refreshBefore`) |
| `events/stream` | Push (SSE) | Streams `notifications/events/{active,event,heartbeat}` from `SubscriptionObject` with cursor resume |
| `events/poll` | Poll | Cursor-paginated event retrieval for local or NAT-bound harnesses |

Subscribing to a deployed `Subscription.template` with `arguments` validates the input against its Effect Schema and automatically instantiates or reuses the matching subscription. See the [library reference](packages/cf-subscriptions/README.md#waking-a-harness-over-mcp-events).

## How it runs on Cloudflare

| Part | Built on | What it does |
|---|---|---|
| Source poller / stream | [Durable Object](https://developers.cloudflare.com/durable-objects/), [alarms](https://developers.cloudflare.com/durable-objects/api/alarms/) | One per distinct source. Holds the HTTP cursor, seen fingerprints, backoff, and outbox—or the shared WebSocket connection for `Source.websocket`. |
| Search and browser sources | [Web Search API](https://developers.cloudflare.com/web-search/), [Browser Run](https://developers.cloudflare.com/browser-run/) | Polled by the same Durable Object: a standing query, an AI extraction of a page, or a Puppeteer script. |
| Push ingestion | Worker `fetch` and [`email`](https://developers.cloudflare.com/email-service/api/route-emails/email-handler/) | Webhooks (signature-verified), [Email Routing](https://developers.cloudflare.com/email-service/configuration/email-routing-addresses/), and a push API for custom sources. |
| Observations | [R2](https://developers.cloudflare.com/r2/) and [D1](https://developers.cloudflare.com/d1/) | Raw content in R2; an envelope with a content hash in D1. |
| Processing | One [Queue](https://developers.cloudflare.com/queues/) | No batching delay. The consumer finds the subscriptions consuming a source in one indexed query. |
| Subscription runtime | Effect, in the Worker | Runs each subscription's stream on one observation and records a trace of every step. |
| Model steps | [Workers AI](https://developers.cloudflare.com/workers-ai/) | Clef, Clairic, text models, embeddings. Identical extractions are shared between subscriptions. |
| Semantic dedup | [Vectorize](https://developers.cloudflare.com/vectorize/) | A later report of the same thing is attached to the first event as corroboration. |
| Durable step state | Durable Object per subscription | `Subscription.scan`, `Subscription.changed`, `Subscription.count`, written by compare-and-swap. |
| Live streams | Same Durable Object | [WebSocket (hibernating)](https://developers.cloudflare.com/durable-objects/best-practices/websockets/) or SSE, resumable from a cursor. |
| Delivery | Worker, then a second Queue | First attempt immediately; failures [retried with backoff](https://developers.cloudflare.com/queues/configuration/batching-retries/) from the delivery queue, then kept as dead. |
| Replay | [Workflow](https://developers.cloudflare.com/workflows/) | A page of observations per step, through any version of a subscription, delivering nothing. |
| Maintenance | [Cron Trigger](https://developers.cloudflare.com/workers/configuration/cron-triggers/) | Syncs code-defined subscriptions after a deploy, re-queues lost work, flags quiet sources, expires old observations. |
| Metering | [Workers Analytics Engine](https://developers.cloudflare.com/analytics/analytics-engine/) | One data point per run: duration, tokens, outcome. |
| Dashboard | Same Worker | Server-rendered. No client framework, no third-party requests. |

### Sources are shared

- **Identity:** source type and fields that affect the returned content.
- **Sharing:** identical source definitions use one poller at the shortest requested interval, or one shared WebSocket connection.
- **Matching:** rules belong to each subscription's relationship with the source.

For example, two subscriptions can read one inbox and match different senders.

A page counts as changed when its readable text changes, not its markup, so a page that embeds a nonce or a timestamp does not report a change on every fetch.

### How a stream runs without running forever

An Effect stream is a programming abstraction, not a durable runtime. Rather than keeping one running in a Worker, Subscriptions runs it in two ways:

- **Once with no observation**, when the subscription is registered, to learn which sources it declares. Every source stream is empty in this mode, so no step executes and no model is called.
- **Once per observation**, with that observation as the only element.

With one observation per run, the runtime has a stable run ID and an exact reference to the input.
It also constrains the stream interface:

| Operator type | Behavior |
|---|---|
| Stateless Effect operators | Process the current observation |
| `Stream.scan`, `Stream.groupedWithin` | See only the current run's input; state does not survive |
| `Subscription.scan`, `Subscription.changed`, `Subscription.count` | Keep state in the subscription Durable Object, by name and partition key |
| Time windows, cross-source joins, late arrivals | Not supported in the Worker/DO runtime. These rules could run on [Basin Pipelines (Arroyo)](#relation-to-basin-pipelines-arroyo). |

[Queues do not guarantee order](https://developers.cloudflare.com/queues/configuration/javascript-apis/#messagebatch).

- A batch processes observations in arrival order.
- `Subscription.changed` uses observation time so older arrivals cannot overwrite newer values.
- A processing consumer with `max_concurrency: 1` serializes processing across batches.
- Serial processing does not establish source chronology. `Subscription.scan` still uses processing order.

## Reliability

Every record that can be written twice has an id derived from its inputs: an observation from its source, item and content; a run from its observation and subscription version; an event from its run; a delivery from its event and destination. A repeat lands on the first.

| If this happens | Then |
|---|---|
| A poll is interrupted after finding something | The item is in the poller's outbox and is handed off on the next alarm. |
| A source starts failing | It backs off with jitter, honors `Retry-After`, and shows as failing with its last error. It picks up what it missed when it recovers. |
| A source goes quiet without erroring | The cron notices it has not reported in three intervals, marks it stale and restarts it. |
| A run fails part way | The queue redelivers; steps that already completed are replayed from their recorded output, so a model is not paid for twice. |
| A model returns something unusable | The run ends as `invalid`, which is recorded separately from a decision not to emit. |
| A destination is down | Other destinations are unaffected. The delivery is retried seven more times over about ten hours, with the same id each time, then kept as dead and can be retried by hand. |
| A queue message is lost | The delivery or run row is still there, overdue, and the cron re-queues it. |

Delivery is at-least-once. Receivers that don't deduplicate can't count on exactly-once side effects. Each destination gets a stable ID so it can recognize repeat deliveries.

## Inspecting, replaying, evaluating

Every observation that reaches a subscription produces a run, and every run records each step: what it was, whether the element passed, how long it took, how many tokens it used, and what came out. The dashboard draws a subscription's pipeline as a narrowing flow from those records, and shows any run step by step.

**Replay** runs retained observations through any version of a subscription and records what it would have emitted. It delivers nothing; there is no option to make it deliver. Each replay is compared with what the subscription actually did with the same observations, and, if you have labeled observations as relevant or not, scored for precision and recall.

```ts
yield* Subscriptions.update("announcements", { plan: stricterPlan });       // version 2, no deploy
const replay = yield* Subscriptions.replay("announcements", { from: "2026-11-01", version: 2 });
// { comparedToLive: { newlyEmitted: 1, noLongerEmitted: 1, ... }, evaluation: { precision: 1, recall: 1, ... } }
```

**Live** consumption is a stream too. The subscription runs whether or not anything is subscribed.

```ts
yield* Subscriptions.events("announcements", { cursor: lastSeen }).pipe(Stream.runForEach(render));
```

## Security

| Boundary | Prototype behavior |
|---|---|
| Outbound URLs | Allow HTTP(S) and WS(S); reject embedded credentials, private addresses, loopback, link-local addresses, and internal hostnames |
| Outbound signatures | Derive a key per destination from the root secret; include a timestamp |
| Inbound webhooks | Verify GitHub, Standard Webhooks, or token authentication when `verify` is set; accept any request when it is absent |
| Source secrets | Refer to environment names; refuse runtime-owned `SUBSCRIPTIONS_*` names |
| API and dashboard | Use one bearer token with constant-time comparison |
| Observed content | Render as text in the dashboard and serve as `text/plain` from the API |
| Plans | Refer to deployed bindings and operators; do not load arbitrary code into the Worker |
| Browser scripts | Execute in Browser Run with the supplied secrets |

Consider using [Cloudflare Access](https://developers.cloudflare.com/cloudflare-one/access-controls/applications/http-apps/self-hosted-public-app/) for a shared deployment.
Receivers must verify outbound signatures and deduplicate repeated deliveries; timestamps alone do not prevent all replay within the acceptance window.

## What is and is not verified

Everything below "tested" runs in the real Workers runtime ([workerd](https://github.com/cloudflare/workerd), through Cloudflare's [Vitest integration](https://developers.cloudflare.com/workers/testing/vitest-integration/)), with real Durable Objects, D1, R2, Queues and Workflows.

**Test coverage** (`pnpm test`):

- The three core architecture tests: two subscriptions sharing one source with different rules and destinations; changing a subscription at runtime and replaying history through it with nothing delivered; and no event lost across a destination outage, a failing source, an interrupted hand-off and an interrupted run.
- Code-defined subscriptions, plans, templates, registered and remote operators.
- RSS, web pages with selectors, custom sources, inbound email, signed inbound webhooks.
- WebSocket sources against a stand-in stream: connecting on demand, sharing one connection, hanging up when unwanted, reconnecting, and reporting a stream that cannot be reached.
- Search and browser sources against stand-ins for `env.AI.websearch` and `env.BROWSER`: keying, `compare`, secrets, error handling, and scripts carried in plans.
- Deduplication with corroboration, durable step state, retries from checkpoints, dead deliveries.
- Live event streams with cursors, MCP Events (`io.modelcontextprotocol/events`: discovery, poll, push SSE, signed webhook handshake/delivery/expiry, and template instantiation), the dashboard, authentication and URL checks.

**Written against Cloudflare's documentation and not yet run against the live service:**

- The Workers AI calls for Clef, Clairic, text models and embeddings. Tests use a scripted stand-in with the documented request and response shapes.
- Vectorize, tested through an in-memory stand-in with the same interface.
- [Browser Run](https://developers.cloudflare.com/browser-run/) (`render: true`, the `json` Quick Action and `script()`) and the [Web Search API](https://developers.cloudflare.com/web-search/), written against the shapes in the installed `@cloudflare/workers-types`. Analytics Engine writes, and the Pi agent in the example, which type-checks against the installed Pi packages and bundles but has not handled a real event.
- Deployment itself. Nothing in this repository has been deployed yet.

**External connectors:** services such as X, OAuth-protected mailboxes, or a browser using local cookies may need a separate connector, on a machine of yours. There are two ways to bring what it sees in.

- Serve it as a stream and let Subscriptions subscribe: declare `Source.websocket({ url })`, and expose the connector through a tunnel. The connector knows nothing about Subscriptions, and is connected to only while a subscription wants it. This is what the [local X stream example](examples/local-x-stream/README.md) does.
- Or publish: declare a `Source.custom`, which reads a named stream. Hold a publisher socket open to `/v1/streams/<name>` and write a record per frame (`Publisher.connect`), or send one record with `POST /v1/streams/<name>`. The stream accepts and retains records whether or not anything subscribes yet.

Either way, the runtime handles matching, processing, and replay as it does for any other source. You may need to acquire the data locally if it lives on a private network or requires a passkey.

**Not built:** multi-tenancy (there is one account and one API token), quotas, cross-account source sharing, internal Cloudflare event sources (R2/D1/Queues Event Subscriptions), publisher-native push, custom model training, and adaptive polling.

## Optional: run the prototype

```sh
pnpm install
pnpm test          # the library's tests, in workerd
```

To deploy the example:

```sh
cd examples/security
wrangler login
wrangler d1 create subscriptions                      # put the database_id it prints in wrangler.jsonc
wrangler r2 bucket create subscriptions-observations
wrangler queues create subscriptions-process
wrangler queues create subscriptions-delivery
wrangler queues create subscriptions-process-dead
wrangler vectorize create subscriptions-dedupe --dimensions=1024 --metric=cosine
wrangler secret put SUBSCRIPTIONS_API_TOKEN
wrangler secret put SUBSCRIPTIONS_SIGNING_SECRET
wrangler deploy
```

The database schema is applied by the Worker itself. Code-defined subscriptions are registered by the cron within a minute of a deploy, or immediately with `curl -X POST https://<worker>/v1/sync -H "Authorization: Bearer $SUBSCRIPTIONS_API_TOKEN"`.

Then open the Worker's URL and sign in with the API token, or create a subscription at runtime. The [library reference](packages/cf-subscriptions/README.md) takes it from there.

```sh
SUBSCRIPTIONS_URL=https://<worker> SUBSCRIPTIONS_API_TOKEN=... bun scripts/demo.ts
```

The example's queue consumer takes ten observations per invocation, and each one costs several D1 queries per subscription, which fits the Workers Paid limits. On the Free plan, where [D1 allows 50 queries per invocation](https://developers.cloudflare.com/d1/platform/limits/), set [`max_batch_size`](https://developers.cloudflare.com/queues/configuration/batching-retries/) to 1.

Email needs a domain on the account with [Email Routing](https://developers.cloudflare.com/email-service/configuration/email-routing-addresses/) pointed at the Worker. Without `VECTORS`, semantic deduplication is skipped. Sources that require `BROWSER` report an error when that binding is absent.

## API

All under `/v1`, with `Authorization: Bearer <SUBSCRIPTIONS_API_TOKEN>`. The `Subscriptions` client in `cf-subscriptions` wraps these as Effects.

| Endpoint | Purpose |
|---|---|
| `POST /v1/subscriptions` | Create a plan-defined subscription, or a new version of one |
| `PUT /v1/subscriptions/:id` | Replace a subscription's plan |
| `GET /v1/subscriptions`, `GET /v1/subscriptions/:id` | List; detail with sources, destinations, versions and step funnel |
| `POST /v1/subscriptions/:id/pause`, `/resume`, `DELETE /v1/subscriptions/:id` | |
| `POST /v1/templates/:name/instances` | Instantiate a deployed template |
| `POST /v1/subscriptions/:id/destinations`, `DELETE /v1/destinations/:id` | |
| `GET /v1/subscriptions/:id/events` | History; or a live stream with `Accept: text/event-stream` or a WebSocket upgrade |
| `GET /v1/subscriptions/:id/runs`, `GET /v1/runs/:id` | Runs, and one run's trace |
| `GET /v1/events/:id`, `GET /v1/deliveries`, `POST /v1/deliveries/:id/retry` | |
| `POST /v1/subscriptions/:id/replay`, `GET /v1/replays/:id` | |
| `PUT /v1/subscriptions/:id/labels/:observation` | Label an observation relevant or not |
| `GET /v1/sources`, `GET /v1/sources/:id`, `POST /v1/sources/:id/poll` | List; detail with live `poller` or `connection` state; trigger immediate poll |
| `GET /v1/streams`, `GET /v1/streams/:name` | Streams, and one stream's connected publishers and subscriptions |
| `GET /v1/streams/:name` with a WebSocket upgrade | Publish: a record per frame, each acknowledged once stored |
| `POST /v1/streams/:name` | Publish one record. `POST /v1/push/:name` is the same thing |
| `GET /v1/observations`, `GET /v1/observations/:id`, `.../content` | |
| `GET /v1/operators/secret?url=` | The signing secret for a remote operator endpoint |
| `POST /v1/sync`, `GET /v1/health` | |
| `POST /mcp` | MCP Events (`io.modelcontextprotocol/events`, SEP-3415) JSON-RPC endpoint for waking agent harnesses. Same bearer token. |
| `POST /in/webhook/:name` | Webhook ingestion. Authenticated per source, by signature. |

## Design decisions

| Design question | Prototype decision | Consequence |
|---|---|---|
| Where does customer code run? | In the defining Worker | A managed service would need isolation, such as Workers for Platforms or Dynamic Workers |
| How much of Effect is supported? | Stateless operators process one observation per run | Durable subscription operators handle cross-observation state |
| One source object or scheduler shards? | One Durable Object per source | `configure`, `stop`, `pollNow`, `status` (polled) and `listen`, `hangUp`, `connection` (WebSocket) leave room for another scheduler implementation |
| Emit now or wait for semantic duplicates? | Emit now; attach later evidence | Live subscribers receive updates; destinations do not receive the event again |
| What is checkpointed? | Completed outputs in the trace stored at run end | Failed-run retries can reuse recorded outputs; there is no write after each step |
| How long is replay history retained? | Thirty days by default, configurable per subscription | Shared sources retain content for the longest requested period; replay reports missing content |

Possible isolation components: [Workers for Platforms](https://developers.cloudflare.com/cloudflare-for-platforms/workers-for-platforms/) and [Dynamic Workers](https://developers.cloudflare.com/dynamic-workers/).

## Layout

```
docs/
  index.html          interactive architecture walkthrough (GitHub Pages)
  architecture.md     runtime ownership, failure handling, and security boundaries
  business-model.md   shared observation economics, publisher tiers, and monetization
  prior-art.md        RSS, WebSub, Yahoo Pipes, and what is actually new
packages/cf-subscriptions/
  README.md           the library reference
  src/index.ts        the SDK: Subscription, Plan, Source, Destination, Clef, Clairic, Llm, Subscriptions, Publisher
  src/worker.ts       Subscriptions.worker, SourceObject, SubscriptionObject, ReplayWorkflow
  src/sdk/            sources, steps, plans and the management client
  src/runtime/        polling, streams, processing, delivery, replay, API, MCP Events (/mcp), dashboard
  test/               the tests described above
examples/security/    a deployable Worker: the security subscription, a template, a Pi agent
examples/prediction-market/
                      a bot that trades a James Bond casting market on paper
examples/no-api/      a web search, a changelog with no feed, a pricing page and a portal, through Browser Run
examples/local-x-stream/
                      x.com push notifications served as a stream from a Mac, which Subscriptions connects to through a tunnel
```
