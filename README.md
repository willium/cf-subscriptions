# Watches

Subscribe software and agents to the outside world, on Cloudflare.

A watch reads from sources (web pages, feeds, APIs, email, webhooks), narrows what it sees through a series of steps, and sends what is left to a destination. It keeps doing that with nothing of yours running: no client, no agent, no process waiting.

```
Sources → Observations → Watches → Events → Destinations
```

An agent should spend nothing on reasoning while there is nothing to reason about, and start working as soon as there is.

**Using it:** the [usage guide](packages/cf-watches/README.md) covers setting up a Worker, every source, step and destination, plans, templates, the client, and testing. The [security example](examples/security/README.md) is a Worker you can deploy, the [prediction market example](examples/prediction-market/README.md) is a small trading bot, and the [no-API example](examples/no-api/README.md) watches a web search, a page with no feed, and a portal behind a login.

This repository is a working implementation of that idea as a library, `cf-watches`, that turns one Worker into the whole platform. It is built only from Cloudflare products: [Workers](https://developers.cloudflare.com/workers/), [Durable Objects](https://developers.cloudflare.com/durable-objects/), [Queues](https://developers.cloudflare.com/queues/), [D1](https://developers.cloudflare.com/d1/), [R2](https://developers.cloudflare.com/r2/), [Workflows](https://developers.cloudflare.com/workflows/), [Workers AI](https://developers.cloudflare.com/workers-ai/) ([Clef](https://developers.cloudflare.com/workers-ai/models/clef/), [Clairic](https://developers.cloudflare.com/workers-ai/models/clairic/), text models, embeddings), [Vectorize](https://developers.cloudflare.com/vectorize/), [Browser Run](https://developers.cloudflare.com/browser-run/), Email Routing (part of [Email Service](https://developers.cloudflare.com/email-service/)), [Workers Analytics Engine](https://developers.cloudflare.com/analytics/analytics-engine/) and the [Agents SDK](https://developers.cloudflare.com/agents/).

## Why this belongs in Cloudflare

Most Cloudflare products can be described in a sentence: [a queue](https://developers.cloudflare.com/queues/), [a cron trigger](https://developers.cloudflare.com/workers/configuration/cron-triggers/), [a durable workflow](https://developers.cloudflare.com/workflows/). They become products when many customers build the same thing by hand on Workers and get the same parts wrong. Watching is one of those things. A cron trigger that fetches a page, compares it with what is in KV and POSTs somewhere is one of the most common Workers there is. Few of them keep a cursor, honour `Retry-After`, survive an interruption between finding something and handing it off, sign what they send, retry a destination that is down, or can say afterwards why something was or was not sent. Those are what this repository is mostly about. Fetching is the easy part.

**Agents need a way to be woken.** An agent that wants to know when something happens either polls on its own [schedule](https://developers.cloudflare.com/agents/runtime/capabilities/scheduler/), paying for a model every time it looks, or waits for someone else's code to call it. Watches is the trigger that sits next to the [Agents SDK](https://developers.cloudflare.com/agents/) and [Workflows](https://developers.cloudflare.com/workflows/). The agent sleeps, cheap steps (filters, then [Clef](https://developers.cloudflare.com/workers-ai/models/clef/) and [Clairic](https://developers.cloudflare.com/workers-ai/models/clairic/)) do the looking, and the agent is woken with an event that already says what happened and where it came from. [Waking a durable agent](#waking-a-durable-agent) shows the one method an agent adds.

**It is made of Cloudflare.** One watch uses Durable Objects, Queues, D1, R2 and Workers AI, plus Vectorize, Browser Run and Workflows when it asks for them. Nothing in it needs a service outside Cloudflare, and every observation it processes is usage of those products.

**A platform can do what a library cannot.** As a library, Watches shares a source between the watches in one account. As a product, it could share sources between accounts, so four thousand accounts watching the same advisory feed would cost one fetch, fanned out. Cloudflare's own event streams, such as [R2 event notifications](https://developers.cloudflare.com/r2/buckets/event-notifications/), [account audit logs](https://developers.cloudflare.com/fundamentals/account/account-security/audit-logs/) and [Radar](https://developers.cloudflare.com/radar/), could become sources that no one else can offer.

**Cloudflare already sits between watchers and the web.** Every watching product runs into the same wall: much of the web is behind Cloudflare, and Cloudflare's [Bot Management](https://developers.cloudflare.com/bots/get-started/bot-management/), [challenges](https://developers.cloudflare.com/cloudflare-challenges/) and [Turnstile](https://developers.cloudflare.com/turnstile/) decide which automated clients get through. Other products deal with that by rotating proxies and solving challenges, which site owners are right to resent. Cloudflare can deal with it by making watching legitimate:

- **Identified.** Every fetch would come from one client, signed with [Web Bot Auth](https://developers.cloudflare.com/bots/reference/bot-verification/web-bot-auth/) and listed in [BotBase](https://developers.cloudflare.com/bots/botbase/) as a [verified bot](https://developers.cloudflare.com/bots/concepts/bot/verified-bots/). Cloudflare's own classification already has a place for it: its behaviours include Feed Fetching and Monitoring & Operations. Watches would be an *Intermediary*, a service many end users operate. Cloudflare is experimenting with forwarding the end user's identity in a `Forwarded` header, so a site owner could apply their preferences per account, not just to Watches as a whole.
- **Well behaved, because verification requires it.** A verified bot must obey `robots.txt` and crawl directives and keep request rates reasonable. The poller already sends conditional requests and backs off when asked. A managed version would add `robots.txt` and per-site limits, which it needs in order to be verified at all.
- **Light on the origin.** For a site behind Cloudflare, a watch could be answered from [Cloudflare's cache](https://developers.cloudflare.com/cache/), or from knowing when that cache was [purged](https://developers.cloudflare.com/cache/how-to/purge-cache/), without a request reaching the origin at all.
- **Paid for, where the site asks.** [Monetization Gateway](https://developers.cloudflare.com/monetization-gateway/) lets a site charge for pages through [x402](https://developers.cloudflare.com/agents/tools/payments/x402/), and its rules can charge only verified bots. A watch could pay the same way. [Pay Per Crawl](https://developers.cloudflare.com/ai-crawl-control/features/pay-per-crawl/what-is-pay-per-crawl/) does the same for AI crawlers specifically. Both are in closed beta. Watching becomes something site owners can sell, not just something they try to stop.

The goal is not to get past protection. It is to be the one watcher that protection is designed to let through, because it is accountable, shared and light. Only the company running that protection can offer it.

The same position is what could pay for it. [Paying for speed](docs/business-model.md) covers how: site owners price how often they can be watched, customers pay for reserved capacity and placement, and who would buy it.

**What it is not.** It is not an integration catalogue. Watches has generic sources (web pages, feeds, APIs, email, webhooks) and a push endpoint for everything else. It does not wrap X, Gmail or Slack, and a product should not either. Nor does it require Effect: Effect is how you write a watch in code, but a plan is JSON, and any client that can send a POST request can create one.

What a first-class version would need that this one does not have is listed under [Not built](#what-is-and-is-not-verified): multi-tenancy, quotas and adaptive polling.

## The whole Worker

```ts
import { Watches } from "cf-watches/worker";
import security from "./watches/security";

export default Watches.worker({ watches: [security] });
export { ReplayWorkflow, SourceObject, WatchObject } from "cf-watches/worker";
```

That default export serves the management API, a dashboard and webhook ingestion on `fetch`, processes observations and retries deliveries on `queue`, receives mail on `email`, and repairs anything an interruption left behind on `scheduled`.

## A watch in code

A watch is an [Effect](https://effect.website) `Stream` from sources to whatever it emits. Sources are real streams, steps are ordinary stream operators, and model steps are functions you pass to `Stream.mapEffect` and `Stream.filterEffect`.

```ts
export default Watch.define("software-security", {
  stream: Stream.mergeAll([
    Source.api({ url: "https://api.github.com/advisories?ecosystem=npm", items: "", key: "ghsa_id", every: "10 minutes" }),
    Source.rss({ urls: ["https://seclists.org/rss/oss-sec.rss"], every: "5 minutes" }),
    Source.web({ url: "https://openssl-library.org/news/vulnerabilities/index.html", match: { selector: "main" } }),
    Source.email({ inbox: "security@example.com", match: { from: ["oss-security@lists.openwall.com"] } }),
    Source.webhook({ name: "github", verify: { scheme: "github", secret: "GITHUB_WEBHOOK_SECRET" } }),
  ], { concurrency: "unbounded" }).pipe(
    Watch.persist({ retention: "30 days" }),
    Watch.deduplicate({ semantic: true }),                              // Vectorize
    Stream.mapEffect(Clairic.extract(Vulnerability)),                   // Workers AI: typed extraction
    Stream.filterEffect(Watch.step("affects-us", affectsOurDependencies)), // your own code
    Stream.filterEffect(Clef.matches("Is this credible and worth investigating now?")), // Workers AI: a decision
  ),

  destinations: [
    Destination.agent({ binding: "SecurityAgent", name: "security-agent", prompt: "Investigate our exposure. Do not merge or deploy." }),
  ],
});
```

The full version is in [`examples/security`](examples/security/src/watches/security.ts).

## A watch as data

Applications that create watches for their users cannot deploy code each time. The same watch can be written as a plan, which is JSON, and created through the API. Nothing is deployed.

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

const watch = yield* Watches.create({ name: "candidate-announcements", plan });
yield* Watches.addDestination(watch.id, Destination.webhook(newsroomEndpoint));
```

A plan and a code-defined watch compile to the same stream and run on the same runtime. Where a code-defined watch would call a function, a plan names one of three things:

| Kind | In a plan | Runs |
|---|---|---|
| Managed | `Plan.extract`, `Plan.filter`, `Plan.deduplicate`, `Plan.generate`, `Plan.changed`, `Plan.count` | In the Worker, from data |
| Registered | `Plan.map(Operator.named("word-count"))` | A function you passed to `Watches.worker({ operators })` |
| Remote | `Plan.map(Operator.remote("https://..."))` | Your HTTP endpoint, called with a signed request |

**Templates** combine the two: code deployed once, instantiated with data as often as you like.

```ts
export const topicMonitor = Watch.template("topic-monitor", {
  input: Schema.Struct({ pages: Schema.Array(Schema.String), question: Schema.String }),
  build: (config) => Source.web({ urls: config.pages }).pipe(Stream.filterEffect(Clef.matches(config.question))),
});

yield* Watches.instantiate("topic-monitor", { pages: [pricingPage], question: "Does this announce a price change?" });
```

## Watching what has no API

Two Cloudflare products cover most of what a feed reader cannot read, and each is a polled source like any other, with a cursor, backoff and shared polling.

**A search becomes a watch.** `Source.search` puts a query to Cloudflare's [Web Search API](https://developers.cloudflare.com/web-search/) (Exa, Linkup or Ceramic, through AI Gateway) on a schedule. A result that was not there before is an observation. The API answers one query once; Watches makes it standing.

```ts
Source.search({ queries: ['"Acme Cloud" launches', '"Acme Cloud" outage'], provider: "exa", every: "1 hour" })
```

**Browser Run turns a page into an API.** `Source.browser` reads a page with no API and no feed, and returns items like an API would. Either Browser Run's [`json` Quick Action](https://developers.cloudflare.com/browser-run/quick-actions/json-endpoint/) reads it with a prompt and a schema, or a Puppeteer function signs in, clicks through and returns JSON. The function runs in Cloudflare's browser through the binding's `script()` method and travels as source text, so a plan created at runtime can carry one.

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

Model steps are typed wrappers over the [Workers AI binding](https://developers.cloudflare.com/workers-ai/configuration/bindings/). A watch is meant to narrow as it goes, so that the expensive steps see very little:

1. **Deterministic filters.** `Watch.where`, source `match` conditions, your own functions. No model.
2. **[Clef](https://developers.cloudflare.com/workers-ai/models/clef/) and [Clef-flash](https://developers.cloudflare.com/workers-ai/models/clef-flash/)** for decisions, **[Clairic](https://developers.cloudflare.com/workers-ai/models/clairic/)** for extraction. Probabilities and typed values, not generated text. Clairic's answers are validated against your Effect Schema, and a field it could not find is reported as invalid, not guessed.
3. **`Llm.extract`, `Llm.matches`, `Llm.generate`** for the few items that need reasoning: any [Workers AI text model](https://developers.cloudflare.com/workers-ai/models/), through [AI Gateway](https://developers.cloudflare.com/ai-gateway/) if you set `WATCHES_AI_GATEWAY`.
4. **An agent**, as a destination, for the fewer still that need work done.

Content from the outside world is always passed as data. LLM steps put instructions in the system message and the observation in the user message; agent destinations pass the prompt and the event as separate arguments.

## Destinations

A destination is an existing Cloudflare product or plain HTTP. Watches owns getting the event there, with a delivery record and retries. What the receiver does next is the receiver's.

| Destination | Delivers by |
|---|---|
| `Destination.webhook(url)` | Signed HTTP POST ([Standard Webhooks](https://www.standardwebhooks.com) headers) |
| `Destination.queue({ binding })` | A message on a [Cloudflare Queue](https://developers.cloudflare.com/queues/) |
| `Destination.workflow({ binding })` | A new [Workflow](https://developers.cloudflare.com/workflows/) instance, with the event id as the instance id |
| `Destination.agent({ binding, name, prompt })` | An [RPC call](https://developers.cloudflare.com/durable-objects/best-practices/create-durable-object-stubs-and-send-requests/) to an [agent's](https://developers.cloudflare.com/agents/) Durable Object |
| `Destination.service({ binding })` | An RPC call over a [service binding](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/) |
| `onEvent` on a code-defined watch | Your own function, retried like any other destination |

### Waking a durable agent

The agent is not part of Watches. It is an agent you already have, with one method added. Here it is a [Pi Durable harness](https://developers.cloudflare.com/agents/harnesses/pi/):

```ts
export class SecurityAgent extends DurableObject<Env> {
  // ...Pi harness set up as in the Cloudflare docs...

  async onWatchEvent(event: WatchEvent<Vulnerability>, { prompt }: { prompt?: string }) {
    return this.harness.submit(`${prompt}\n\n<event>\n${JSON.stringify(event.data)}\n</event>`, {
      operationId: event.id,
      entry: { kind: "watch.event", data: { eventId: event.id, observationIds: [...event.observationIds] } },
    });
  }
}
```

Pi's `submit` returns once the input is durably stored and before any model runs, which is exactly the line between the two systems: Watches records the delivery as done when it has the receipt, and Pi's own lifecycle runs the task and resumes it after an eviction or a deploy. The event id is the operation id, so a retried delivery gets the same receipt back instead of starting a second investigation. See [`examples/security/src/agent.ts`](examples/security/src/agent.ts).

## How it runs on Cloudflare

| Part | Built on | What it does |
|---|---|---|
| Source poller | [Durable Object](https://developers.cloudflare.com/durable-objects/), [alarms](https://developers.cloudflare.com/durable-objects/api/alarms/) | One per distinct source. Holds the HTTP cursor, fingerprints of what it has seen, backoff, and an outbox. |
| Search and browser sources | [Web Search API](https://developers.cloudflare.com/web-search/), [Browser Run](https://developers.cloudflare.com/browser-run/) | Polled by the same Durable Object: a standing query, an AI extraction of a page, or a Puppeteer script. |
| Push ingestion | Worker `fetch` and [`email`](https://developers.cloudflare.com/email-service/api/route-emails/email-handler/) | Webhooks (signature-verified), [Email Routing](https://developers.cloudflare.com/email-service/configuration/email-routing-addresses/), and a push API for custom sources. |
| Observations | [R2](https://developers.cloudflare.com/r2/) and [D1](https://developers.cloudflare.com/d1/) | Raw content in R2; an envelope with a content hash in D1. |
| Processing | One [Queue](https://developers.cloudflare.com/queues/) | No batching delay. The consumer finds the watches consuming a source in one indexed query. |
| Watch runtime | Effect, in the Worker | Runs each watch's stream on one observation and records a trace of every step. |
| Model steps | [Workers AI](https://developers.cloudflare.com/workers-ai/) | Clef, Clairic, text models, embeddings. Identical extractions are shared between watches. |
| Semantic dedup | [Vectorize](https://developers.cloudflare.com/vectorize/) | A later report of the same thing is attached to the first event as corroboration. |
| Durable step state | Durable Object per watch | `Watch.scan`, `Watch.changed`, `Watch.count`, written by compare-and-swap. |
| Live streams | Same Durable Object | [WebSocket (hibernating)](https://developers.cloudflare.com/durable-objects/best-practices/websockets/) or SSE, resumable from a cursor. |
| Delivery | Worker, then a second Queue | First attempt immediately; failures [retried with backoff](https://developers.cloudflare.com/queues/configuration/batching-retries/) from the delivery queue, then kept as dead. |
| Replay | [Workflow](https://developers.cloudflare.com/workflows/) | A page of observations per step, through any version of a watch, delivering nothing. |
| Maintenance | [Cron Trigger](https://developers.cloudflare.com/workers/configuration/cron-triggers/) | Syncs code-defined watches after a deploy, re-queues lost work, flags quiet sources, expires old observations. |
| Metering | [Workers Analytics Engine](https://developers.cloudflare.com/analytics/analytics-engine/) | One data point per run: duration, tokens, outcome. |
| Dashboard | Same Worker | Server-rendered. No client framework, no third-party requests. |

### Sources are shared

A source's identity is its type and everything that affects what it returns. Two watches that name the same feed the same way get the same source and the same poller, running at the faster of the cadences they asked for. Conditions such as `match: { from: [...] }` belong to the relationship between a watch and a source, so two watches can read one inbox and match different senders.

A page counts as changed when its readable text changes, not its markup, so a page that embeds a nonce or a timestamp does not report a change on every fetch.

### How a stream runs without running forever

An Effect stream is a programming abstraction, not a durable runtime, and Watches does not try to keep one alive in a Worker. It runs each watch's stream in two ways:

- **Once with no observation**, when the watch is registered, to learn which sources it declares. Every source stream is empty in this mode, so no step executes and no model is called.
- **Once per observation**, with that observation as the only element.

One observation per run gives every event exact provenance and every run a stable identity, which is what makes at-least-once delivery from the queue safe. It also means in-memory stream state does not carry between observations. `Stream.scan` or `Stream.groupedWithin` will type-check and will see one element. State that has to survive is kept by `Watch.scan`, `Watch.changed` and `Watch.count`, which declare a name and a partition key and store their state in the watch's Durable Object.

[Queues do not promise order](https://developers.cloudflare.com/queues/configuration/javascript-apis/#messagebatch). Observations in a batch are processed in arrival order, and `Watch.changed` compares by when each observation was made, so a late arrival cannot overwrite a newer value. For strict ordering across batches, set the processing consumer's [`max_concurrency`](https://developers.cloudflare.com/queues/configuration/consumer-concurrency/) to 1.

## Reliability

Every record that can be written twice has an id derived from its inputs: an observation from its source, item and content; a run from its observation and watch version; an event from its run; a delivery from its event and destination. A repeat lands on the first.

| If this happens | Then |
|---|---|
| A poll is interrupted after finding something | The item is in the poller's outbox and is handed off on the next alarm. |
| A source starts failing | It backs off with jitter, honours `Retry-After`, and shows as failing with its last error. It picks up what it missed when it recovers. |
| A source goes quiet without erroring | The cron notices it has not reported in three intervals, marks it stale and restarts it. |
| A run fails part way | The queue redelivers; steps that already completed are replayed from their recorded output, so a model is not paid for twice. |
| A model returns something unusable | The run ends as `invalid`, which is recorded separately from a decision not to emit. |
| A destination is down | Other destinations are unaffected. The delivery is retried seven more times over about ten hours, with the same id each time, then kept as dead and can be retried by hand. |
| A queue message is lost | The delivery or run row is still there, overdue, and the cron re-queues it. |

Delivery is at-least-once. Exactly-once side effects cannot be promised to a receiver that does not deduplicate; every destination is given a stable id for that purpose.

## Inspecting, replaying, evaluating

Every observation that reaches a watch produces a run, and every run records each step: what it was, whether the element passed, how long it took, how many tokens it used, and what came out. The dashboard draws a watch's pipeline as a narrowing flow from those records, and shows any run step by step.

**Replay** runs retained observations through any version of a watch and records what it would have emitted. It delivers nothing; there is no option to make it deliver. Each replay is compared with what the watch actually did with the same observations, and, if you have labelled observations as relevant or not, scored for precision and recall.

```ts
yield* Watches.update("announcements", { plan: stricterPlan });       // version 2, no deploy
const replay = yield* Watches.replay("announcements", { from: "2026-11-01", version: 2 });
// { comparedToLive: { newlyEmitted: 1, noLongerEmitted: 1, ... }, evaluation: { precision: 1, recall: 1, ... } }
```

**Live** consumption is a stream too. The watch runs whether or not anything is subscribed.

```ts
yield* Watches.events("announcements", { cursor: lastSeen }).pipe(Stream.runForEach(render));
```

## Security

- Every outbound URL, whether a source, a webhook or a remote operator, is checked before use: http or https only, no embedded credentials, no private, loopback or link-local addresses, no internal hostnames.
- Outbound webhooks are signed with a key derived per destination from one root secret. Nothing is stored. Signatures cover a timestamp, so a captured request cannot be replayed later.
- Inbound webhooks are verified per source (GitHub, Standard Webhooks, or a bearer token) when the source declares `verify`. A webhook source declared without it accepts any request.
- Secrets never appear in a plan. Sources refer to them by the name of an environment variable. Watches' own secrets (`WATCHES_*`) cannot be named by a source at all, since a browser script could send what it is given anywhere.
- The API and dashboard use one bearer token, compared in constant time. For anything shared, put the Worker behind [Cloudflare Access](https://developers.cloudflare.com/cloudflare-one/access-controls/applications/http-apps/self-hosted-public-app/).
- Observed content is rendered as text in the dashboard and served as `text/plain` from the API.
- Plans and API-created destinations can only refer to bindings and operators that the Worker's owner deployed. Arbitrary customer code is never loaded into the Worker. A browser source's script is the one piece of code a plan can carry, and it runs in Browser Run's browser, not in the Worker.

## What is and is not verified

Everything below "tested" runs in the real Workers runtime ([workerd](https://github.com/cloudflare/workerd), through Cloudflare's [Vitest integration](https://developers.cloudflare.com/workers/testing/vitest-integration/)), with real Durable Objects, D1, R2, Queues and Workflows.

**Tested** (41 tests, `pnpm test`):

- The spec's three architecture tests: two watches sharing one source with different rules and destinations; changing a watch at runtime and replaying history through it with nothing delivered; and no event lost across a destination outage, a failing source, an interrupted hand-off and an interrupted run.
- Code-defined watches, plans, templates, registered and remote operators.
- RSS, web pages with selectors, custom sources, inbound email, signed inbound webhooks.
- Search and browser sources against stand-ins for `env.AI.websearch` and `env.BROWSER`: keying, `compare`, secrets, error handling, and scripts carried in plans.
- Deduplication with corroboration, durable step state, retries from checkpoints, dead deliveries.
- Live event streams with cursors, the dashboard, authentication and URL checks.

**Written against Cloudflare's documentation and not yet run against the live service:**

- The Workers AI calls for Clef, Clairic, text models and embeddings. Tests use a scripted stand-in with the documented request and response shapes.
- Vectorize, tested through an in-memory stand-in with the same interface.
- [Browser Run](https://developers.cloudflare.com/browser-run/) (`render: true`, the `json` Quick Action and `script()`) and the [Web Search API](https://developers.cloudflare.com/web-search/), written against the shapes in the installed `@cloudflare/workers-types`. Analytics Engine writes, and the Pi agent in the example, which type-checks against the installed Pi packages and bundles but has not handled a real event.
- Deployment itself. Nothing in this repository has been deployed yet.

**Left to you because it is outside Cloudflare:** sources Cloudflare cannot acquire itself, such as X, a Gmail mailbox, or a browser on your own machine that has to be you (your cookies, your network, a passkey). Watches has no API wrappers for services like these and does not intend to. Each is a `Source.custom` that your own connector pushes to through `POST /v1/push/<name>`; from there it is matched, processed and replayed like any other source.

**Not built:** multi-tenancy (there is one account and one API token), quotas, custom model training, and adaptive polling.

## Getting started

```sh
pnpm install
pnpm test          # the library's tests, in workerd
```

To deploy the example:

```sh
cd examples/security
wrangler login
wrangler d1 create watches                      # put the database_id it prints in wrangler.jsonc
wrangler r2 bucket create watches-observations
wrangler queues create watches-process
wrangler queues create watches-delivery
wrangler queues create watches-process-dead
wrangler vectorize create watches-dedupe --dimensions=1024 --metric=cosine
wrangler secret put WATCHES_API_TOKEN
wrangler secret put WATCHES_SIGNING_SECRET
wrangler deploy
```

The database schema is applied by the Worker itself. Code-defined watches are registered by the cron within a minute of a deploy, or immediately with `curl -X POST https://<worker>/v1/sync -H "Authorization: Bearer $WATCHES_API_TOKEN"`.

Then open the Worker's URL and sign in with the API token, or create a watch at runtime. The [usage guide](packages/cf-watches/README.md) takes it from there.

```sh
WATCHES_URL=https://<worker> WATCHES_API_TOKEN=... bun scripts/demo.ts
```

The example's queue consumer takes ten observations per invocation, and each one costs several D1 queries per watch, which fits the Workers Paid limits. On the Free plan, where [D1 allows 50 queries per invocation](https://developers.cloudflare.com/d1/platform/limits/), set [`max_batch_size`](https://developers.cloudflare.com/queues/configuration/batching-retries/) to 1.

Email needs a domain on the account with [Email Routing](https://developers.cloudflare.com/email-service/configuration/email-routing-addresses/) pointed at the Worker. Vectorize and Browser Run are optional: without those bindings, semantic deduplication and rendered pages are skipped and everything else works.

## API

All under `/v1`, with `Authorization: Bearer <WATCHES_API_TOKEN>`. The `Watches` client in `cf-watches` wraps these as Effects.

| | |
|---|---|
| `POST /v1/watches` | Create a plan-defined watch, or a new version of one |
| `PUT /v1/watches/:id` | Replace a watch's plan |
| `GET /v1/watches`, `GET /v1/watches/:id` | List; detail with sources, destinations, versions and step funnel |
| `POST /v1/watches/:id/pause`, `/resume`, `DELETE /v1/watches/:id` | |
| `POST /v1/templates/:name/instances` | Instantiate a deployed template |
| `POST /v1/watches/:id/destinations`, `DELETE /v1/destinations/:id` | |
| `GET /v1/watches/:id/events` | History; or a live stream with `Accept: text/event-stream` or a WebSocket upgrade |
| `GET /v1/watches/:id/runs`, `GET /v1/runs/:id` | Runs, and one run's trace |
| `GET /v1/events/:id`, `GET /v1/deliveries`, `POST /v1/deliveries/:id/retry` | |
| `POST /v1/watches/:id/replay`, `GET /v1/replays/:id` | |
| `PUT /v1/watches/:id/labels/:observation` | Label an observation relevant or not |
| `GET /v1/sources`, `GET /v1/sources/:id`, `POST /v1/sources/:id/poll` | |
| `POST /v1/push/:name` | Feed a custom source |
| `GET /v1/observations`, `GET /v1/observations/:id`, `.../content` | |
| `GET /v1/operators/secret?url=` | The signing secret for a remote operator endpoint |
| `POST /v1/sync`, `GET /v1/health` | |
| `POST /in/webhook/:name` | Webhook ingestion. Authenticated per source, by signature. |

## The spec's open questions, as answered here

1. **Where do code-defined watches run?** In the Worker that defines them. That is the right answer for a self-hosted library. A managed service would need [Workers for Platforms](https://developers.cloudflare.com/cloudflare-for-platforms/workers-for-platforms/) or [Dynamic Workers](https://developers.cloudflare.com/dynamic-workers/) to isolate customer code; plans, registered operators and remote operators already avoid the need for most uses.
2. **How much of Effect's stream API is honest?** Everything stateless, on one observation at a time. Operators that span observations are replaced by durable ones that say where their state lives.
3. **Individual Durable Objects or scheduler shards?** One per source, behind an interface (`configure`, `stop`, `pollNow`, `status`) that would not change if pollers were grouped.
4. **Semantic deduplication: emit now or wait?** Emit now. A later report of the same thing is attached to the existing event and announced to live subscribers as an update. It is not redelivered to destinations.
5. **What is checkpointed?** Each completed step's output is part of the run's trace, which is written once when the run ends. A failed run's trace is what the retry resumes from, so checkpointing adds no writes of its own.
6. **Retention for replay.** Per watch, 30 days by default; a source keeps its observations for the longest retention any watch reading it asked for. A replay reports how many observations it could no longer read.

## Layout

```
packages/cf-watches/
  README.md           the usage guide
  src/index.ts        the SDK: Watch, Plan, Source, Destination, Clef, Clairic, Llm, Watches
  src/worker.ts       Watches.worker, SourceObject, WatchObject, ReplayWorkflow
  src/sdk/            sources, steps, plans and the management client
  src/runtime/        polling, processing, delivery, replay, API, dashboard
  test/               the tests described above
examples/security/    a deployable Worker: the security watch, a template, a Pi agent
examples/prediction-market/
                      a bot that trades a James Bond casting market on paper
examples/no-api/      a web search, a changelog with no feed, a pricing page and a portal, through Browser Run
```
