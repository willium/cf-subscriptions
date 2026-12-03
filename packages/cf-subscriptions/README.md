# cf-subscriptions

This reference shows the prototype SDK through code examples and runtime behavior.
The walkthrough shows a proposed Workers binding that uses the same names. See [the proposed binding](../../README.md#the-proposed-binding).
For the product thesis and architectural positioning, start with the [repository overview](../../README.md).

| Form | Example use | Update path |
|---|---|---|
| Code | Custom security rules | Deploy with the Worker |
| JSON plan | Subscriptions created by an application or agent | Management API |
| Template | User-configured deployed logic | Instantiate with data |

The sections below retain implementation detail for reviewing the design. Setup and testing are optional.

- [Set up a Worker](#set-up-a-worker)
- [Define a subscription in code](#define-a-subscription-in-code)
- [Sources](#sources)
- [Steps](#steps)
- [Model steps](#model-steps)
- [State that survives between runs](#state-that-survives-between-runs)
- [Destinations](#destinations)
- [Subscriptions as data: plans](#subscriptions-as-data-plans)
- [Templates](#templates)
- [The client](#the-client)
- [Receiving events](#receiving-events)
- [Waking a harness over MCP Events](#waking-a-harness-over-mcp-events)
- [Feeding a source from outside](#feeding-a-source-from-outside)
- [Replay and labels](#replay-and-labels)
- [What a run records](#what-a-run-records)
- [Testing your subscriptions](#testing-your-subscriptions)
- [Reference: bindings and secrets](#reference-bindings-and-secrets)

## Define a subscription in code

A subscription is an Effect `Stream` that starts from sources and ends with whatever should be emitted. Every element that reaches the end becomes an event.

```ts
// src/subscriptions/releases.ts
import { Stream } from "effect";
import { Destination, Source, Subscription } from "cf-subscriptions";

export default Subscription.define("releases", {
  stream: Source.rss({ url: "https://blog.cloudflare.com/rss/", every: "5 minutes" }).pipe(
    Subscription.deduplicate(),
    Stream.filter((entry) => /workers/i.test(entry.text)),
    Stream.map((entry) => ({ title: entry.data.title, link: entry.url })),
  ),
  destinations: [Destination.webhook("https://example.com/hooks/releases")],
});
```

Several sources are merged with Effect's own operator:

```ts
stream: Stream.mergeAll([Source.rss({ ... }), Source.web({ ... }), Source.email({ ... })], { concurrency: "unbounded" }).pipe(...)
```

`Subscription.define` takes:

| Option | |
|---|---|
| `stream` | Sources piped through steps. |
| `destinations` | Where events go. See [Destinations](#destinations). |
| `onEvent` | `(event, env) => Effect \| Promise`. Your own code, run for each event and retried like any other destination. |

Two things to know about how the stream runs:

| Mode | Input | Constraint |
|---|---|---|
| Registration | Empty streams, used to discover sources | Build from module-time values; do not read `env` during construction |
| Processing | One observation | Stateless operators work normally; in-memory accumulation does not span runs |

Use [durable steps](#state-that-survives-between-runs) for accumulation across observations.

Changing a code-defined subscription means deploying. Each deploy becomes a new version of the subscription if you bind `CF_VERSION_METADATA`.

## Sources

Each `Source.*` call returns a stream of observations. Polled sources share one poller per distinct source, however many subscriptions use it, at the fastest cadence any of them asks for. A WebSocket source shares one connection the same way.

The built-in sources are the ones Cloudflare can acquire itself. Everything else is a [custom source](#feeding-a-source-from-outside) that something of yours pushes to, so there are no per-service API wrappers in the library.

| Source | An observation is | Options |
|---|---|---|
| `Source.web` | A change to a page's readable text | `url` or `urls`, `every`, `render`, `headers`, `match` |
| `Source.rss` | A new or revised entry (RSS or Atom) | `url` or `urls`, `every`, `backfill`, `match` |
| `Source.api` | A new item, or a change to the whole response | `url`, `method`, `headers`, `body`, `items`, `key`, `every`, `backfill`, `match` |
| `Source.search` | A result that was not in the results before | `query` or `queries`, `provider`, `limit`, `gateway`, `every`, `backfill`, `match` |
| `Source.browser` | A new item, or a change, in what Browser Run read | `url`, `extract` or `script`, `secrets`, `items`, `key`, `compare`, `timeout`, `every`, `backfill`, `match` |
| `Source.websocket` | A message on a stream Subscriptions holds a connection to | `url`, `headers`, `key`, `match` |
| `Source.email` | A message delivered by Email Routing | `inbox`, `match` |
| `Source.webhook` | A request to `/in/webhook/<name>` | `name`, `verify`, `match` |
| `Source.custom` | A record published to the stream `/v1/streams/<name>` | `name`, `match` |

```ts
Source.web({
  url: "https://example.com/pricing",
  every: "1 minute",              // or schedule: Schedule.spaced("1 minute"). Default 5 minutes, minimum 5 seconds.
  render: true,                   // use Browser Run. Needs the BROWSER binding. Off by default.
  match: { selector: "#plans" },  // only this part of the page, and only changes to it
});

Source.api({
  url: "https://api.github.com/advisories?ecosystem=npm",
  headers: { authorization: { secret: "GITHUB_TOKEN" } },  // read from env at request time, never stored
  items: "",        // path to an array in the response; "" is the response itself
  key: "ghsa_id",   // what identifies an item; defaults to a hash of it
  backfill: 5,      // emit up to 5 existing items on first sight. Default 0: only what is new.
});

Source.email({
  inbox: "press@example.com",
  match: { from: ["press@campaign.example"], subject: { contains: "announcement" } },
});

Source.webhook({
  name: "github",
  verify: { scheme: "github", secret: "GITHUB_WEBHOOK_SECRET" },  // or "standard-webhooks", or "token"
});
```

The first time a polled source is checked, what is already there is taken as the baseline and not emitted, unless you set `backfill`.

### Searches

`Source.search` puts a query to the web on a schedule through Cloudflare's [Web Search API](https://developers.cloudflare.com/web-search/), which the `AI` binding exposes as `env.AI.websearch()`. Each result is an item keyed by its URL. Only the URL counts, so a provider rewording a snippet is not a change; a page that was not in the results before is. A search becomes a standing subscription to what the web says next.

```ts
Source.search({
  queries: ['"Acme Cloud" launches', '"Acme Cloud" outage'],
  provider: "exa",       // "ceramic" (the default), "exa" or "linkup"
  limit: 10,             // results per check, 1 to 10. The API does not paginate.
  every: "1 hour",       // the default. Each check is billed at the provider's list price.
});
```

| Search detail | Behavior |
|---|---|
| `data` | `{ url, title?, description?, lastModifiedDate?, query, rank }` |
| `text` | Title, description, and URL |
| Billing | AI Gateway credits |
| Gateway selection | Source `gateway`, then `SUBSCRIPTIONS_AI_GATEWAY`, then `default` |
| Binding version used by the prototype | workerd 1.20260924.1 / Wrangler 4.141.0 or later |
| Result filtering | Use `match` or a model step for narrower results |

Check the [Web Search documentation](https://developers.cloudflare.com/web-search/) for current provider capabilities and service availability.

### Streams

`Source.websocket` subscribes to a stream someone else serves: a public firehose, a market feed, or a process on a machine of yours behind a tunnel. Subscriptions makes the connection; the other end only has to accept it and write messages.

```ts
Source.websocket<{ id: string; kind: string; size: number }>({
  url: "wss://feed.example.com/market",
  headers: { authorization: { secret: "FEED_AUTHORIZATION" } },
  key: "id",
  match: { where: Where.field("data.kind").eq("trade") },
})
```

| Behavior | |
|---|---|
| Connecting | When the first active subscription wants the stream. Subscriptions that name the same `url`, `headers` and `key` share one connection. |
| Hanging up | When the last of them is paused or removed. A stream nothing reads is not connected to. |
| Messages | Each text or binary message is one observation. JSON is parsed into `data`; anything else is kept as text. |
| Identity | `key` is a path within a JSON message to what identifies it. Without it, a hash of the message. Either way the same message twice is one observation, so a stream that replays recent messages on reconnect is safe. |
| Authentication | `headers` are sent with the connection request. A `{ secret }` value is read from the Worker's environment when connecting, and is never stored in a plan. |
| Losing the connection | Reconnects with a growing delay, and looks every 30 seconds in case the connection ended without a close. After three failures in a row the source is reported as failing. |
| What is missed | Messages sent while disconnected are not seen unless the stream sends them again. |

`GET /v1/sources/:id` reports the connection: whether it is up, since when, how many messages have arrived and the last error.

Limits of this implementation: the stream cannot be sent anything, so a feed that expects a subscribe message after connecting is not supported yet, and only WebSockets are spoken, not server-sent events. The connection is held by the source's Durable Object, which stays awake for as long as it is connected.

### Pages with no API

`Source.browser` reads something that has no API and no feed through [Browser Run](https://developers.cloudflare.com/browser-run/), and treats what comes back like an API response: one item per element of `items`, keyed by `key`, or one document. It works in one of two ways.

With `extract`, the [`json` Quick Action](https://developers.cloudflare.com/browser-run/quick-actions/json-endpoint/) renders the page and Browser Run's model reads it into the shape you give. An Effect Schema is converted to JSON Schema.

```ts
Source.browser({
  url: "https://acme.example.com/changelog",
  extract: { prompt: "List every release on this changelog.", schema: Schema.Struct({ releases: Schema.Array(Release) }) },
  items: "releases",
  key: "version",
  compare: ["version", "date", "title"],  // only these decide whether a release changed
  every: "1 hour",
});
```

A model's wording drifts between reads, so set `compare` to the fields that mean something. Without it, any difference in an item is a change.

With `script`, a Puppeteer function drives the page: it signs in, picks options, clicks through, and returns JSON. It runs in Cloudflare's browser through the binding's `script()` method, not in your Worker.

```ts
Source.browser({
  url: "https://acme.example.com/pricing",
  script: async ({ page, url }) => {
    await page.goto(url, { waitUntil: "networkidle0" });
    await page.click("[data-billing=monthly]");
    return page.$$eval("[data-plan]", (cards: Array<any>) =>
      cards.map((card) => ({ plan: card.dataset.plan, price: card.querySelector("[data-price]")?.textContent })));
  },
  items: "",
  key: "plan",
  compare: ["price"],
  every: "6 hours",
});
```

| Browser script constraint | Effect |
|---|---|
| Only function source is sent | Imports and module closures are unavailable; plans can carry the script as a string |
| Named secrets are read at execution | `secrets: ["PORTAL_PASSWORD"]` becomes `secrets.PORTAL_PASSWORD`; values are not stored in the subscription |
| `SUBSCRIPTIONS_*` names are refused | Sources cannot request the runtime's own secrets |
| Page callbacks need anonymous functions | Bundler-generated `__name()` helpers are unavailable after callbacks are serialized into the page |
| `timeout` is at most two minutes | Caps each browser run |
| Default interval is 30 minutes | Browser checks cost more than ordinary fetches |
| Local Quick Actions and `script()` need `remote: true` | Calls use the remote browser binding |

`Source.web({ render: true })` is still the way to observe a page's text when it only needs JavaScript to render. Use `Source.browser` when you want structured items, or when the page needs to be operated.

[`examples/no-api`](../../examples/no-api) is a Worker with all three: a search, a changelog read by `extract`, and a pricing page and a signed-in portal read by `script`.

### Matching

`match` says which part of a source this subscription wants. It belongs to the subscription, not the source, so two subscriptions can read one inbox and match different senders. It runs before any step, and costs nothing.

| Key | Keeps observations where |
|---|---|
| `from` | `metadata.from` is in the list. Set for email; set it yourself when pushing. |
| `subject.contains` | The subject contains the text |
| `contains` | The text contains any of the given strings |
| `selector` | The page has content matching the CSS selector, and that content changed |
| `where` | A [condition](#conditions-as-data) on the observation holds |

### What an observation looks like

```ts
interface Observation<T> {
  id: string; sourceId: string;
  observedAt: string; publishedAt?: string;
  contentType: string; contentHash: string; contentRef: string;  // contentRef is the R2 key
  url?: string; previousId?: string;
  metadata: Record<string, unknown>;  // title, from, subject, author, kept request headers
  text: string;                       // plain text: what models read and `contains` searches
  data: T;                            // parsed: a feed entry, a JSON value, an email, { html, title }
}
```

## Steps

These are stream operators. Use them with `.pipe(...)`.

| Step | Does |
|---|---|
| `Subscription.deduplicate()` | Drops elements this subscription has already seen. Defaults to an observation's content hash; pass `{ by: (x) => string }` to choose. |
| `Subscription.deduplicate({ semantic: true })` | Also drops elements that mean the same as an earlier one, and attaches them to that event as evidence. Needs `AI` and `VECTORS`. |
| `Subscription.where(condition)` | Keeps elements meeting a [condition written as data](#conditions-as-data). |
| `Subscription.persist({ retention: "30 days" })` | Sets how long this subscription's observations are kept. Default 30 days. |
| `Subscription.step("name", fn)` | Wraps your own function so it shows up, named and timed, in the run trace. |
| `Subscription.observation` | An Effect giving the observation being processed, for steps further down that have moved on to derived values. |

Your own functions go straight into Effect's operators. Wrap them with `Subscription.step` if you want to see them in the dashboard:

```ts
Stream.filterEffect(Subscription.step("affects-us", (v: Vulnerability) => Effect.succeed(ourDependencies.has(v.package)))),
```

## Model steps

Each returns a function for `Stream.mapEffect` or `Stream.filterEffect`. All of them call Workers AI through the `AI` binding.

```ts
import { Schema, Stream } from "effect";
import { Clairic, Clef, Llm } from "cf-subscriptions";

const Announcement = Schema.Struct({
  subject: Schema.String.annotate({ description: "What is being announced" }),
  date: Schema.optional(Schema.String),
  location: Schema.optional(Schema.String),
});

stream.pipe(
  Stream.mapEffect(Clairic.extract(Announcement)),                                // → { subject, date?, location? }
  Stream.filterEffect(Clef.matches("Is this a new public event?", { threshold: 0.8 })),
  Stream.mapEffect(Llm.generate("Summarize this in one sentence.")),              // → string
);
```

| Step | Returns | Notes |
|---|---|---|
| `Clairic.extract(schema)` | The decoded value | The schema becomes Clairic's typed fields; `description` annotations become per-field instructions. |
| `Clef.matches(question, options)` | `boolean` | Passes at or above `threshold` (default 0.5). `model: "clef-flash"` for the hot path. |
| `Clef.decide(question, options)` | `Decision` | The same question, without filtering. |
| `Llm.extract(schema, { model, instructions })` | The decoded value | Structured output from any Workers AI text model. |
| `Llm.matches(question, { model, threshold })` | `boolean` | Keeps the model's reasoning on the decision. |
| `Llm.generate(instructions, { model })` | `string` | |

Things worth knowing:

| Model behavior | Detail |
|---|---|
| Clairic schema depth | Scalars, literal unions, dates, lists, flat objects, and lists of flat objects |
| Unsupported nesting | Rejected when the subscription is defined; `Llm.extract` does not have this restriction |
| Missing required field | Run outcome is `invalid`, with the field named; use `Schema.optional` when absence is acceptable |
| Last decision | Attached as `event.decision`: `{ score, label, reason? }` |
| Extraction cache | Identical fields and content can share inference across subscriptions |
| Default LLM | `@cf/meta/llama-3.3-70b-instruct-fp8-fast` |
| AI Gateway | Set `SUBSCRIPTIONS_AI_GATEWAY` to route model calls |

## State that survives between runs

For decisions that need more than one observation. Each keeps its state in the subscription's Durable Object, under a `name` and a partition `key`.

```ts
// Emit only when the price for a SKU changes.
Subscription.changed({ name: "price", key: (p: Price) => p.sku, value: (p) => p.amount })

// Count distinct outlets reporting a topic within an hour. Emits { value, count }.
Subscription.count({ name: "reports", key: (r: Report) => r.topic, distinct: (r) => r.outlet, within: "1 hour" })

// A fold: emits the new state for each element.
Subscription.scan({ name: "total", key: (o: Order) => o.customer, initial: 0, step: (sum, o) => sum + o.amount })
```

- `Subscription.changed` passes nothing the first time it sees a key; there is nothing to compare with yet.
- State values must be JSON.
- A run that is retried does not apply its update twice.
- Queues do not guarantee order. `Subscription.changed` compares by when each observation was made, so a late arrival cannot overwrite a newer value. `Subscription.scan` applies elements in the order they are processed; if that matters, set `max_concurrency: 1` on the processing queue's consumer.

## Destinations

Destinations are data: they name a URL or a binding. Add them in code with `destinations: [...]`, or at any time through the API.

```ts
Destination.webhook("https://example.com/hooks/subscription")
Destination.webhook({ url: "https://example.com/hooks/subscription", headers: { "x-team": "security" } })
Destination.queue({ binding: "ALERTS" })                        // message: { type: "subscription.event", event }
Destination.workflow({ binding: "INVESTIGATE" })                // params: the event; instance id: the event id
Destination.agent({ binding: "SecurityAgent", name: "security-agent", prompt: "Investigate this." })
Destination.service({ binding: "NOTIFIER", method: "notify" })  // RPC: notify(event, { deliveryId })
```

An agent destination calls `onSubscriptionEvent(event, { prompt, deliveryId })` on the named Durable Object (`method` changes the name). Return as soon as the work is accepted; delivery succeeds when the call returns, and whatever it returns is kept on the delivery record. A complete agent is in [`examples/security/src/agent.ts`](../../examples/security/src/agent.ts).

Every destination is delivered to separately. The first attempt happens straight after the event is recorded. A failure is retried seven more times over about ten hours, then the delivery is kept as dead and can be retried from the dashboard or with `POST /v1/deliveries/:id/retry`.

A destination cannot name one of the bindings Subscriptions itself runs on.

## Subscriptions as data: plans

A plan is the same subscription written as JSON, so it can be created and changed through the API without deploying. Build it with `Plan` and `pipe`:

```ts
import { pipe } from "effect";
import { Decide, Extract, Operator, Plan, Source, Where } from "cf-subscriptions";

const plan = pipe(
  Plan.from(Source.rss({ url: feed }), Source.email({ inbox: "press@example.com" })),
  Plan.retain("14 days"),
  Plan.deduplicate(),
  Plan.filter(Where.field("text").matches("launch|announc"), "mentions-a-launch"),
  Plan.extract(Announcement, Extract.model("clairic")),
  Plan.filter(Decide.model("clef", { question: "Is this a new public event?", threshold: 0.8 })),
  Plan.map(Operator.named("word-count")),
);
```

| Plan step | Same as |
|---|---|
| `Plan.deduplicate({ by, semantic })` | `Subscription.deduplicate`. `by` is a dotted path. |
| `Plan.filter(condition, label?)` | `Subscription.where` |
| `Plan.filter(Decide.model(...))` | `Clef.matches` or `Llm.matches` |
| `Plan.decide(Decide.model(...))` | `Clef.decide`: records the decision without filtering |
| `Plan.extract(schema, Extract.model(...))` | `Clairic.extract` or `Llm.extract` |
| `Plan.generate(instructions, { model })` | `Llm.generate` |
| `Plan.map(target)` | A registered or remote operator |
| `Plan.changed({ name, key, value })` | `Subscription.changed`, with dotted paths |
| `Plan.count({ name, key, within, distinct, atLeast })` | `Subscription.count`, passing once `atLeast` is reached |
| `Plan.retain(duration)` | `Subscription.persist` |

`Extract.model` and `Decide.model` take `"clairic"`, `"clef"`, `"clef-flash"`, or any Workers AI text model id. `Extract.operator(name)` / `Decide.operator(name, options)` use a registered function, and `Extract.remote(url)` / `Decide.remote(url, options)` an endpoint.

### Conditions as data

```ts
Where.field("data.severity").in(["high", "critical"])
Where.all(Where.field("text").contains("price"), Where.not(Where.field("metadata.from").eq("noreply@example.com")))
```

Paths are dotted and read from the element: for an observation, `text`, `url`, `data.title`, `metadata.from`; after an extraction, the extracted fields. Comparisons are `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `contains`, `matches` (a case-insensitive regular expression) and `exists`.

### Custom logic in a plan

A plan cannot contain a function, so it names one.

**Registered operators** are functions deployed with the Worker:

```ts
Subscriptions.worker({
  operators: {
    "word-count": (input, { observation, env }) => Effect.succeed({ words: observation.text.split(/\s+/).length }),
  },
});
```

They may return an Effect, a Promise or a plain value.

**Remote operators** are HTTP endpoints. Subscriptions sends a signed `POST`:

```json
{ "type": "map", "input": { "...": "the current element" }, "observation": { "id": "obs_...", "sourceId": "src_...", "contentHash": "..." } }
```

`type` is `map`, `extract` (with `fields`) or `decide` (with `question`). Answer with `{ "output": ... }`. For `decide`, the output is a number, a boolean, or `{ score, label?, reason? }`. Requests are signed the same way as webhooks; get the secret for your endpoint with `Subscriptions.operatorSecret(url)` and check it with [`verifySignature`](#receiving-events).

## Templates

A template is code deployed once and instantiated with data.

```ts
export const topicMonitor = Subscription.template("topic-monitor", {
  input: Schema.Struct({ pages: Schema.Array(Schema.String), question: Schema.String }),
  build: (config) =>
    Source.web({ urls: config.pages, every: "5 minutes" }).pipe(
      Stream.filterEffect(Clef.matches(config.question, { model: "clef-flash" })),
    ),
  destinations: (config) => [],   // optional
});

export default Subscriptions.worker({ templates: [topicMonitor] });
```

```ts
const sub = yield* Subscriptions.instantiate("topic-monitor", { pages: [pricingPage], question: "Is this a price change?" }, { name: "acme-pricing" });
```

The input is validated against the schema. Instantiating again with the same name and different input creates a new version of that instance.

## The client

`Subscriptions` wraps the management API as Effects. Provide it with where the Worker is:

```ts
import { Effect, Stream } from "effect";
import { Destination, Subscriptions } from "cf-subscriptions";

const program = Effect.gen(function* () {
  const sub = yield* Subscriptions.create({ name: "announcements", plan });
  const hook = yield* Subscriptions.addDestination(sub.name, Destination.webhook("https://example.com/hooks"));
  console.log(hook.secret);   // whsec_...: what the receiver verifies signatures with
});

await Effect.runPromise(program.pipe(Effect.provide(Subscriptions.client({ url: "https://<worker>", token }))));
```

From another Worker, pass a service binding's fetch so the call never leaves Cloudflare: `Subscriptions.client({ url: "https://subscriptions", token, fetch: env.SUBSCRIPTIONS.fetch.bind(env.SUBSCRIPTIONS) })`.

| Call | |
|---|---|
| `Subscriptions.create({ name, plan })` | Create a plan-defined subscription, or a new version if the name exists |
| `Subscriptions.update(subscription, { plan })` | Replace the plan |
| `Subscriptions.instantiate(template, input, { name })` | Create or reconfigure a template instance |
| `Subscriptions.list()`, `Subscriptions.get(subscription)` | |
| `Subscriptions.pause(subscription)`, `Subscriptions.resume(subscription)`, `Subscriptions.remove(subscription)` | Pausing releases the subscription's sources |
| `Subscriptions.addDestination(subscription, destination)`, `Subscriptions.removeDestination(id)` | |
| `Subscriptions.events(subscription, { cursor })` | A `Stream` of events: history after the cursor, then live |
| `Subscriptions.replay(subscription, { from, to, version })`, `Subscriptions.replayStatus(id)` | |
| `Subscriptions.label(subscription, observationId, relevant)` | |
| `Subscriptions.push(name, record)` | Publish one record to a stream |
| `Publisher.connect({ url, token }, name)` | Hold a socket open to a stream and publish to it: `publish(record)`, `writable`, `close()` |
| `Subscriptions.operatorSecret(url)` | The signing secret for a remote operator |
| `Subscriptions.sync()` | Register code-defined subscriptions after a deploy |

A subscription can be named or addressed by id anywhere a `subscription` argument appears. Failures are `SubscriptionsError` with `status` and `message`. The same endpoints are listed as HTTP in the [repository README](../../README.md#api).

### Following events live

```ts
yield* Subscriptions.events<Announcement>("announcements", { cursor: lastSeenSeq }).pipe(
  Stream.runForEach((event) => Effect.sync(() => render(event))),
);
```

Each event carries `seq`. Keep the last one you handled and pass it as `cursor` to resume. Without the client, request `GET /v1/subscriptions/:id/events` with `Accept: text/event-stream`, or as a WebSocket upgrade; messages are `{ type: "event" | "event.updated", seq, event }`. An `event.updated` means an event you already have gained a corroborating observation.

## Receiving events

An event:

```ts
interface SubscriptionEvent<A> {
  id: string;                  // stable: use it to discard repeats
  subscriptionId: string; subscriptionVersion: number;
  createdAt: string;
  observationIds: string[];    // what it rests on
  data: A;                     // whatever came out of the stream
  decision?: { score: number; label?: string; reason?: string };
}
```

A subscription with no transforming steps emits the observation in compact form: `{ url, publishedAt, contentType, metadata, text, data }`.

A webhook is a `POST` of `{ "type": "subscription.event", "event": { ... } }` with [Standard Webhooks](https://www.standardwebhooks.com) headers. Verify it before trusting it:

```ts
import { verifySignature } from "cf-subscriptions";

export default {
  async fetch(request: Request, env: Env) {
    const body = await request.text();
    if (!(await verifySignature(env.SUBSCRIPTION_SECRET, request.headers, body))) return new Response("bad signature", { status: 401 });
    const { event } = JSON.parse(body);
    // request.headers.get("webhook-id") is the same on every retry of this delivery.
    return new Response("ok");
  },
};
```

`verifySignature` rejects a wrong signature and a timestamp more than five minutes old. Delivery is at-least-once, so make the handler safe to repeat. Answer with a 2xx within 15 seconds; anything else is retried.

## Waking a harness over MCP Events

The Worker exposes `POST /mcp` implementing the [MCP Events extension](https://modelcontextprotocol.io/extensions/events/overview) (`io.modelcontextprotocol/events`, SEP-3415, protocol revision `2026-07-28`), authenticated with `Authorization: Bearer <SUBSCRIPTIONS_API_TOKEN>`.

Any active subscription or deployed template is advertised via `events/list`. Pass optional `description` and `output` (an Effect Schema) to `Subscription.define` or `Subscription.template` to publish human-readable descriptions and `payloadSchema`; a template's `input` schema is published automatically as `inputSchema`.

```ts
export const topicMonitor = Subscription.template("topic-monitor", {
  description: "Watch web pages for a topic.",
  input: Schema.Struct({ pages: Schema.Array(Schema.String), question: Schema.String }),
  output: Schema.Struct({ url: Schema.String, summary: Schema.String }),
  build: (config) => ...,
});
```

Three delivery modes are supported for every event type:

| Mode | JSON-RPC method | Best for |
|---|---|---|
| Webhook | `events/subscribe`, `events/unsubscribe` | Durable remote harnesses (cloud agents, another Worker). Requires an HTTPS callback URL and client-supplied `whsec_...` secret. |
| Push | `events/stream` | Running containers or session harnesses. Returns SSE frames carrying `notifications/events/{active,event,heartbeat}`. |
| Poll | `events/poll` | Local CLIs or desktop harnesses behind NAT. Returns batched occurrences, `cursor`, `hasMore`, `truncated`, and `nextPollMs`. |

When a harness calls `events/subscribe`:

1. Subscriptions sends a signed `{ "type": "verification", "challenge": "..." }` POST with `X-MCP-Subscription-Id` and Standard Webhooks headers (`webhook-id: msg_verification_...`). The endpoint must echo `{ "challenge": "..." }` with a 2xx response; failure returns JSON-RPC error `-32027`.
2. The client's `whsec_...` secret is encrypted at rest with AES-GCM keyed from `SUBSCRIPTIONS_SIGNING_SECRET` and never returned by `/v1/subscriptions/:id`.
3. Each emitted event is delivered as a SEP-3415 occurrence (`{ eventId, name, timestamp, data, cursor, _meta }`) with `webhook-id` equal to `eventId` and `X-MCP-Subscription-Id` set to the subscription id, retried through `DELIVERY_QUEUE` on failure.
4. Re-subscribing with the same `(name, arguments, delivery.url)` refreshes the TTL (`refreshBefore`) and rotates the secret in place. Expired subscriptions stop receiving deliveries immediately and are pruned by the scheduled handler.

Calling `events/subscribe`, `events/poll`, or `events/stream` against a deployed template with `arguments` validates the arguments against the template's Effect Schema and automatically instantiates or reuses the underlying subscription.

## Feeding a source from outside

For something Cloudflare cannot acquire itself—a social network's API, a mailbox behind OAuth, a browser on your own machine—there are two ways in:

- **Serve a stream ([`Source.websocket`](#streams)):** expose a WebSocket (e.g. behind a Cloudflare Tunnel) and let Subscriptions connect on demand. Your connector holds no Cloudflare credentials and stays idle when nothing subscribes. See [`examples/local-x-stream`](../../examples/local-x-stream/README.md).
- **Publish to a stream (`Source.custom`):** hold a publisher socket open to `/v1/streams/<name>`, or send one record at a time over HTTP, when outbound-only connections are simpler.

A custom source has no poller. It reads a **stream**: a named, retained log that something of yours publishes to. The subscription does not know the difference.

A stream belongs to neither side. It exists from the first time a publisher or a subscription names it, a publisher can write before anything subscribes, and what it wrote is retained for a subscription that arrives later to replay.

Declare the source with the shape of what will be published, and match on that shape:

```ts
Source.custom<{ author: string; text: string; isRepost?: boolean }>({
  name: "researchers",
  match: { contains: ["vulnerability", "CVE-"], where: Where.field("data.isRepost").ne(true) },
})
```

A process that keeps running holds a publisher open and writes a record whenever it has one:

```ts
import { Publisher } from "cf-subscriptions";

const researchers = await Publisher.connect({ url: SUBSCRIPTIONS_URL, token: SUBSCRIPTIONS_API_TOKEN }, "researchers");

for await (const post of posts()) {
  await researchers.publish({ json: { author: post.author, text: post.text }, itemKey: post.id });
}
// or, if what you have is already a stream of records:
await records.pipeTo(researchers.writable);
```

`publish` resolves when the record is stored. The publisher reconnects by itself, and sends again whatever was not acknowledged; a record that had in fact arrived is recognized and nothing runs twice. `GET /v1/streams/researchers` lists who is connected.

On the wire this is one WebSocket to `/v1/streams/<name>`, a JSON record per frame with a `seq` of the publisher's choosing, and a reply per frame: `{ "ack": seq, "observationId", "duplicate" }` or `{ "error", "seq", "retryable" }`. A client that cannot set headers offers the token as a subprotocol: `["cf-subscriptions.publish.v1", "bearer.<base64url token>"]`. `ping` is answered with `pong` without waking anything.

For a single record, a request does the same:

```sh
curl -X POST https://<worker>/v1/streams/researchers \
  -H "Authorization: Bearer $SUBSCRIPTIONS_API_TOKEN" -H "content-type: application/json" \
  -d '{ "json": { "author": "researcher1", "text": "New vulnerability in libfoo" }, "itemKey": "post-123" }'
```

A browser you run yourself is the same thing. Publish the page it rendered as HTML, and selectors work as they do for `Source.web`:

```ts
// On your own machine, on whatever schedule you like.
const myBrowser = await Publisher.connect({ url: SUBSCRIPTIONS_URL, token: SUBSCRIPTIONS_API_TOKEN }, "my-browser");
const page = await browser.newPage();
for (;;) {
  await page.goto(url);
  await myBrowser.publish({ itemKey: url, url, contentType: "text/html", body: await page.content() });
  await new Promise((r) => setTimeout(r, 60_000));
}
```

| Field | |
|---|---|
| `body` or `json` | The content: raw text, or a JSON value. One is required. |
| `itemKey` | What identifies the item at its source. Defaults to a hash of the content, so publishing the same content twice is one observation. |
| `contentType` | Defaults to `application/json` for `json` and `text/plain` for `body`. Use `text/html` for a page. |
| `url`, `publishedAt`, `metadata` | Optional. `metadata.from` and `metadata.subject` are what `match.from` and `match.subject` check. |

| Custom source condition | Behavior or alternative |
|---|---|
| No subscription reads the stream yet | The stream is created, idle, and retains what is published for a later subscription to replay |
| Publisher stops sending | No stale-source detection: the stream has no schedule. `GET /v1/streams/<name>` shows who is connected |
| Scheduled acquisition is required | Use `Source.browser`, or expose an HTTP connector as `Source.api` |
| Access needs local cookies, a private network, or a passkey | Serve a local stream over a tunnel (`Source.websocket`) or publish its output (`Source.custom`) |

Webhooks from third parties go to `POST /in/webhook/<name>` with no bearer token; declare `verify` on the source so they are authenticated by signature.

## Replay and labels

A replay runs the observations a subscription's sources still retain through any version of the subscription, and records what it would have emitted. It never delivers.

```ts
const { id } = yield* Subscriptions.replay("announcements", { from: "2026-11-01", to: "2026-11-29", version: 2 });
const result = yield* Subscriptions.replayStatus(id);   // poll until status is "complete"
```

The summary reports the outcome counts, tokens used, how the replay compares with what the subscription did live (`newlyEmitted`, `noLongerEmitted`, ...), and how many observations were past retention.

Label observations to measure a subscription instead of eyeballing it:

```ts
yield* Subscriptions.label("announcements", observationId, true);   // it should have been emitted
```

Any replay over labelled observations also reports precision and recall. Replay two versions, or two thresholds, and compare. Labels can be set from a run's page in the dashboard too.

Code-defined subscriptions can only be replayed with the code that is currently deployed.

## What a run records

Every observation that reaches a subscription produces a run with one of four outcomes:

| Outcome | Means | Retried |
|---|---|---|
| `emitted` | At least one event came out | |
| `filtered` | A step decided there was nothing to emit. The reason names the step. | |
| `invalid` | A model's answer could not be used | No |
| `failed` | Something broke: a model was unreachable, an operator threw | Yes, from the last completed step |

Each run keeps a trace: for every step its name, whether the element passed, how long it took, tokens used, and what came out. `GET /v1/runs/:id` returns it, and the dashboard shows it. Steps built into the library and anything wrapped in `Subscription.step` appear in the trace; a bare `Stream.map` does not.

## Testing your subscriptions

Use Cloudflare's Vitest integration so tests run in the Workers runtime, and replace the two things that would otherwise leave it:

```ts
// test/worker.ts
export default Subscriptions.worker({
  subscriptions: [security],
  ai: () => async (model, input) => scripted(model, input),   // stands in for Workers AI
  vectors: () => inMemoryVectors,                             // stands in for Vectorize
});
export { ReplayWorkflow, SourceObject, SubscriptionObject } from "cf-subscriptions/worker";
```

Outbound `fetch` (feeds, pages, webhooks) is the global one, so `vi.spyOn(globalThis, "fetch")` replaces the network. Trigger a poll with `runDurableObjectAlarm(env.SOURCE.getByName(sourceId))` from `cloudflare:test` instead of waiting for it.

This package's own [`test/`](test) directory is a worked example: [`helpers.ts`](test/helpers.ts) has the network and API helpers, and [`fixtures.ts`](test/fixtures.ts) the scripted model.

```sh
pnpm test        # from this directory or the repository root
pnpm typecheck
```

## Reference: bindings and secrets

Binding names are fixed. See [`examples/security/wrangler.jsonc`](../../examples/security/wrangler.jsonc) for the configuration of each.

| Binding | Product | Required | Without it |
|---|---|---|---|
| `DB` | D1 | Yes | |
| `BLOBS` | R2 | Yes | |
| `PROCESS_QUEUE` | Queues (producer and consumer) | Yes | |
| `DELIVERY_QUEUE` | Queues (producer and consumer) | Yes | |
| `SOURCE` | Durable Object, class `SourceObject` | Yes | |
| `SUBSCRIPTION` | Durable Object, class `SubscriptionObject` | Yes | |
| `AI` | Workers AI, and the Web Search API | For model steps and `Source.search` | Model steps fail with a clear error; search sources report one |
| `REPLAY` | Workflow, class `ReplayWorkflow` | No | Replays run in the background of the request that started them |
| `VECTORS` | Vectorize, 1024 dimensions, cosine | No | Semantic deduplication is skipped |
| `BROWSER` | Browser Run | For `render: true` and `Source.browser` | Those sources report an error |
| `METRICS` | Analytics Engine | No | No per-run data points |
| `CF_VERSION_METADATA` | Version metadata | No | A deploy only makes a new subscription version when its sources change |

Both Durable Object classes use SQLite storage (`new_sqlite_classes`).

| Secret or variable | |
|---|---|
| `SUBSCRIPTIONS_API_TOKEN` | Bearer token for `/v1` and the dashboard. Without it both refuse every request. |
| `SUBSCRIPTIONS_SIGNING_SECRET` | Root secret for outbound signatures. Without it webhooks cannot be delivered. |
| `SUBSCRIPTIONS_AI_GATEWAY` | Optional. An AI Gateway id to route model calls through. |
| Anything named in `{ secret: "NAME" }`, `verify.secret` or a browser source's `secrets` | Read from the environment when used. Names beginning with `SUBSCRIPTIONS_` cannot be given to a source. |

Queue consumers should use `max_batch_timeout: 0` so an observation is processed as soon as it is queued. The cron trigger should run every minute.

## Set up a Worker

The package is not published to npm yet. Use it from this workspace: copy [`examples/security`](../../examples/security) and depend on `"cf-subscriptions": "workspace:*"`. It ships as TypeScript source, which Wrangler bundles directly.

There are two entry points:

| Import | Use it for |
|---|---|
| `cf-subscriptions` | Defining subscriptions and plans, and the management client. Runs anywhere. |
| `cf-subscriptions/worker` | The Worker itself. Re-exports everything in `cf-subscriptions`. |

**1. The entry point.** This is the whole Worker:

```ts
// src/index.ts
import { Subscriptions } from "cf-subscriptions/worker";
import security from "./subscriptions/security";

export default Subscriptions.worker({
  subscriptions: [security],   // subscriptions defined in code
  templates: [],               // templates the API can instantiate
  operators: {},               // functions that plans can call by name
});

export { ReplayWorkflow, SourceObject, SubscriptionObject } from "cf-subscriptions/worker";
```

**2. The bindings.** Copy [`examples/security/wrangler.jsonc`](../../examples/security/wrangler.jsonc). Six bindings are required and the rest switch features on; the full list is in the [reference](#reference-bindings-and-secrets). Include the cron trigger: it is what registers code-defined subscriptions after a deploy and repairs interrupted work.

**3. The secrets.**

```sh
wrangler secret put SUBSCRIPTIONS_API_TOKEN       # bearer token for the API and dashboard
wrangler secret put SUBSCRIPTIONS_SIGNING_SECRET  # root secret for signing outbound requests
```

**4. Deploy.** There is no migration step; the Worker creates and updates its own D1 schema.

```sh
wrangler deploy
curl -X POST https://<worker>/v1/sync -H "Authorization: Bearer $SUBSCRIPTIONS_API_TOKEN"
```

`/v1/sync` registers the subscriptions defined in code and starts their source pollers. If you skip it, the cron does the same within a minute.

**5. Look at it.** Open the Worker's URL and sign in with the API token.
