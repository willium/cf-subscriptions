# cf-watches

How to use the library. For what Watches is and how it is built, see the [repository README](../../README.md).

- [Set up a Worker](#set-up-a-worker)
- [Define a watch in code](#define-a-watch-in-code)
- [Sources](#sources)
- [Steps](#steps)
- [Model steps](#model-steps)
- [State that survives between runs](#state-that-survives-between-runs)
- [Destinations](#destinations)
- [Watches as data: plans](#watches-as-data-plans)
- [Templates](#templates)
- [The client](#the-client)
- [Receiving events](#receiving-events)
- [Feeding a source from outside](#feeding-a-source-from-outside)
- [Replay and labels](#replay-and-labels)
- [What a run records](#what-a-run-records)
- [Testing your watches](#testing-your-watches)
- [Reference: bindings and secrets](#reference-bindings-and-secrets)

## Set up a Worker

The package is not published to npm yet. Use it from this workspace: copy [`examples/security`](../../examples/security) and depend on `"cf-watches": "workspace:*"`. It ships as TypeScript source, which Wrangler bundles directly.

There are two entry points:

| Import | Use it for |
|---|---|
| `cf-watches` | Defining watches and plans, and the management client. Runs anywhere. |
| `cf-watches/worker` | The Worker itself. Re-exports everything in `cf-watches`. |

**1. The entry point.** This is the whole Worker:

```ts
// src/index.ts
import { Watches } from "cf-watches/worker";
import security from "./watches/security";

export default Watches.worker({
  watches: [security],   // watches defined in code
  templates: [],         // templates the API can instantiate
  operators: {},         // functions that plans can call by name
});

export { ReplayWorkflow, SourceObject, WatchObject } from "cf-watches/worker";
```

**2. The bindings.** Copy [`examples/security/wrangler.jsonc`](../../examples/security/wrangler.jsonc). Six bindings are required and the rest switch features on; the full list is in the [reference](#reference-bindings-and-secrets). Include the cron trigger: it is what registers code-defined watches after a deploy and repairs interrupted work.

**3. The secrets.**

```sh
wrangler secret put WATCHES_API_TOKEN       # bearer token for the API and dashboard
wrangler secret put WATCHES_SIGNING_SECRET  # root secret for signing outbound requests
```

**4. Deploy.** There is no migration step; the Worker creates and updates its own D1 schema.

```sh
wrangler deploy
curl -X POST https://<worker>/v1/sync -H "Authorization: Bearer $WATCHES_API_TOKEN"
```

`/v1/sync` registers the watches defined in code and starts their source pollers. If you skip it, the cron does the same within a minute.

**5. Look at it.** Open the Worker's URL and sign in with the API token.

## Define a watch in code

A watch is an Effect `Stream` that starts from sources and ends with whatever should be emitted. Every element that reaches the end becomes an event.

```ts
// src/watches/releases.ts
import { Stream } from "effect";
import { Destination, Source, Watch } from "cf-watches";

export default Watch.define("releases", {
  stream: Source.rss({ url: "https://blog.cloudflare.com/rss/", every: "5 minutes" }).pipe(
    Watch.deduplicate(),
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

`Watch.define` takes:

| Option | |
|---|---|
| `stream` | Sources piped through steps. |
| `destinations` | Where events go. See [Destinations](#destinations). |
| `onEvent` | `(event, env) => Effect \| Promise`. Your own code, run for each event and retried like any other destination. |

Two things to know about how the stream runs:

- **It runs once per observation**, with that observation as its only element. Ordinary operators (`map`, `filter`, `mapEffect`, `filterEffect`, `flatMap`) behave as you expect. Operators that accumulate across elements (`Stream.scan`, `Stream.groupedWithin`, `Stream.debounce`) only ever see one, so use the [durable ones](#state-that-survives-between-runs) instead.
- **It also runs once with nothing in it**, when the watch is registered, to find out which sources it declares. Build the stream from values available when the module loads; do not read `env` while constructing it.

Changing a code-defined watch means deploying. Each deploy becomes a new version of the watch if you bind `CF_VERSION_METADATA`.

## Sources

Each `Source.*` call returns a stream of observations. Polled sources share one poller per distinct source, however many watches use it, at the fastest cadence any of them asks for.

The built-in sources are the ones Cloudflare can acquire itself. Everything else is a [custom source](#feeding-a-source-from-outside) that something of yours pushes to, so there are no per-service API wrappers in the library.

| Source | An observation is | Options |
|---|---|---|
| `Source.web` | A change to a page's readable text | `url` or `urls`, `every`, `render`, `headers`, `match` |
| `Source.rss` | A new or revised entry (RSS or Atom) | `url` or `urls`, `every`, `backfill`, `match` |
| `Source.api` | A new item, or a change to the whole response | `url`, `method`, `headers`, `body`, `items`, `key`, `every`, `backfill`, `match` |
| `Source.search` | A result that was not in the results before | `query` or `queries`, `provider`, `limit`, `gateway`, `every`, `backfill`, `match` |
| `Source.browser` | A new item, or a change, in what Browser Run read | `url`, `extract` or `script`, `secrets`, `items`, `key`, `compare`, `timeout`, `every`, `backfill`, `match` |
| `Source.email` | A message delivered by Email Routing | `inbox`, `match` |
| `Source.webhook` | A request to `/in/webhook/<name>` | `name`, `verify`, `match` |
| `Source.custom` | Whatever you push to `/v1/push/<name>` | `name`, `match` |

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

`Source.search` puts a query to the web on a schedule through Cloudflare's [Web Search API](https://developers.cloudflare.com/web-search/), which the `AI` binding exposes as `env.AI.websearch()`. Each result is an item keyed by its URL. Only the URL counts, so a provider rewording a snippet is not a change; a page that was not in the results before is. A search becomes a watch on what the web says next.

```ts
Source.search({
  queries: ['"Acme Cloud" launches', '"Acme Cloud" outage'],
  provider: "exa",       // "ceramic" (the default), "exa" or "linkup"
  limit: 10,             // results per check, 1 to 10. The API does not paginate.
  every: "1 hour",       // the default. Each check is billed at the provider's list price.
});
```

An observation's `data` is `{ url, title?, description?, lastModifiedDate?, query, rank }`, and its `text` is the title, description and URL. Searches are billed to AI Gateway credits and logged in the gateway named by `gateway`, else `WATCHES_AI_GATEWAY`, else `default`. The binding needs workerd 1.20260924.1 (Wrangler 4.141.0) or later. Web Search is in open beta. It has no date or domain filters yet, so narrow results with `match` or a model step.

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

- **Only the function's source is sent.** It cannot use imports or anything else from its module. Because it is source text, a [plan](#watches-as-data-plans) can carry a script too, as a string, and a browser watch can be created at runtime with no deploy.
- **Secrets** named in `secrets: ["PORTAL_PASSWORD"]` arrive as `secrets.PORTAL_PASSWORD`. They are read from the Worker's environment when the script runs and are never stored in the watch. Names beginning with `WATCHES_` are refused.
- **Keep callbacks that run inside the page anonymous.** Wrangler's bundler wraps named functions in a `__name()` call. Watches defines `__name` for the script itself, but a callback passed to `page.$$eval` or `page.evaluate` is serialised again into the page, where `__name` does not exist.
- `timeout` caps a run, at most two minutes. The default interval is 30 minutes, because a browser session costs far more than a fetch.
- Quick Actions and `script()` do not run in local development unless the `browser` binding has `"remote": true`.

`Source.web({ render: true })` is still the way to watch a page's text when it only needs JavaScript to render. Use `Source.browser` when you want structured items, or when the page needs to be operated.

[`examples/no-api`](../../examples/no-api) is a Worker with all three: a search, a changelog read by `extract`, and a pricing page and a signed-in portal read by `script`.

### Matching

`match` says which part of a source this watch wants. It belongs to the watch, not the source, so two watches can read one inbox and match different senders. It runs before any step, and costs nothing.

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
| `Watch.deduplicate()` | Drops elements this watch has already seen. Defaults to an observation's content hash; pass `{ by: (x) => string }` to choose. |
| `Watch.deduplicate({ semantic: true })` | Also drops elements that mean the same as an earlier one, and attaches them to that event as evidence. Needs `AI` and `VECTORS`. |
| `Watch.where(condition)` | Keeps elements meeting a [condition written as data](#conditions-as-data). |
| `Watch.persist({ retention: "30 days" })` | Sets how long this watch's observations are kept. Default 30 days. |
| `Watch.step("name", fn)` | Wraps your own function so it shows up, named and timed, in the run trace. |
| `Watch.observation` | An Effect giving the observation being processed, for steps further down that have moved on to derived values. |

Your own functions go straight into Effect's operators. Wrap them with `Watch.step` if you want to see them in the dashboard:

```ts
Stream.filterEffect(Watch.step("affects-us", (v: Vulnerability) => Effect.succeed(ourDependencies.has(v.package)))),
```

## Model steps

Each returns a function for `Stream.mapEffect` or `Stream.filterEffect`. All of them call Workers AI through the `AI` binding.

```ts
import { Schema, Stream } from "effect";
import { Clairic, Clef, Llm } from "cf-watches";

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

- **Clairic schemas are shallow.** Fields can be strings, numbers, booleans, literal unions, dates, lists of those, flat objects, and lists of flat objects. Anything deeper is rejected when the watch is defined, not on the first observation. `Llm.extract` has no such limit.
- **A required field Clairic cannot find ends the run as `invalid`**, with the field named. That is recorded separately from `filtered`. Make a field `Schema.optional` if its absence is fine.
- **The last decision in a run is attached to the event** as `event.decision` (`{ score, label, reason? }`).
- **Identical extractions are cached**, so two watches asking for the same fields from the same content share one inference.
- **`Llm` steps default to** `@cf/meta/llama-3.3-70b-instruct-fp8-fast`. Set `WATCHES_AI_GATEWAY` to route every model call through an AI Gateway.

## State that survives between runs

For decisions that need more than one observation. Each keeps its state in the watch's Durable Object, under a `name` and a partition `key`.

```ts
// Emit only when the price for a SKU changes.
Watch.changed({ name: "price", key: (p: Price) => p.sku, value: (p) => p.amount })

// Count distinct outlets reporting a topic within an hour. Emits { value, count }.
Watch.count({ name: "reports", key: (r: Report) => r.topic, distinct: (r) => r.outlet, within: "1 hour" })

// A fold: emits the new state for each element.
Watch.scan({ name: "total", key: (o: Order) => o.customer, initial: 0, step: (sum, o) => sum + o.amount })
```

- `Watch.changed` passes nothing the first time it sees a key; there is nothing to compare with yet.
- State values must be JSON.
- A run that is retried does not apply its update twice.
- Queues do not guarantee order. `Watch.changed` compares by when each observation was made, so a late arrival cannot overwrite a newer value. `Watch.scan` applies elements in the order they are processed; if that matters, set `max_concurrency: 1` on the processing queue's consumer.

## Destinations

Destinations are data: they name a URL or a binding. Add them in code with `destinations: [...]`, or at any time through the API.

```ts
Destination.webhook("https://example.com/hooks/watch")
Destination.webhook({ url: "https://example.com/hooks/watch", headers: { "x-team": "security" } })
Destination.queue({ binding: "ALERTS" })                        // message: { type: "watch.event", event }
Destination.workflow({ binding: "INVESTIGATE" })                // params: the event; instance id: the event id
Destination.agent({ binding: "SecurityAgent", name: "security-agent", prompt: "Investigate this." })
Destination.service({ binding: "NOTIFIER", method: "notify" })  // RPC: notify(event, { deliveryId })
```

An agent destination calls `onWatchEvent(event, { prompt, deliveryId })` on the named Durable Object (`method` changes the name). Return as soon as the work is accepted; delivery succeeds when the call returns, and whatever it returns is kept on the delivery record. A complete agent is in [`examples/security/src/agent.ts`](../../examples/security/src/agent.ts).

Every destination is delivered to separately. The first attempt happens straight after the event is recorded. A failure is retried seven more times over about ten hours, then the delivery is kept as dead and can be retried from the dashboard or with `POST /v1/deliveries/:id/retry`.

A destination cannot name one of the bindings Watches itself runs on.

## Watches as data: plans

A plan is the same watch written as JSON, so it can be created and changed through the API without deploying. Build it with `Plan` and `pipe`:

```ts
import { pipe } from "effect";
import { Decide, Extract, Operator, Plan, Source, Where } from "cf-watches";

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
| `Plan.deduplicate({ by, semantic })` | `Watch.deduplicate`. `by` is a dotted path. |
| `Plan.filter(condition, label?)` | `Watch.where` |
| `Plan.filter(Decide.model(...))` | `Clef.matches` or `Llm.matches` |
| `Plan.decide(Decide.model(...))` | `Clef.decide`: records the decision without filtering |
| `Plan.extract(schema, Extract.model(...))` | `Clairic.extract` or `Llm.extract` |
| `Plan.generate(instructions, { model })` | `Llm.generate` |
| `Plan.map(target)` | A registered or remote operator |
| `Plan.changed({ name, key, value })` | `Watch.changed`, with dotted paths |
| `Plan.count({ name, key, within, distinct, atLeast })` | `Watch.count`, passing once `atLeast` is reached |
| `Plan.retain(duration)` | `Watch.persist` |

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
Watches.worker({
  operators: {
    "word-count": (input, { observation, env }) => Effect.succeed({ words: observation.text.split(/\s+/).length }),
  },
});
```

They may return an Effect, a Promise or a plain value.

**Remote operators** are HTTP endpoints. Watches sends a signed `POST`:

```json
{ "type": "map", "input": { "...": "the current element" }, "observation": { "id": "obs_...", "sourceId": "src_...", "contentHash": "..." } }
```

`type` is `map`, `extract` (with `fields`) or `decide` (with `question`). Answer with `{ "output": ... }`. For `decide`, the output is a number, a boolean, or `{ score, label?, reason? }`. Requests are signed the same way as webhooks; get the secret for your endpoint with `Watches.operatorSecret(url)` and check it with [`verifySignature`](#receiving-events).

## Templates

A template is code deployed once and instantiated with data.

```ts
export const topicMonitor = Watch.template("topic-monitor", {
  input: Schema.Struct({ pages: Schema.Array(Schema.String), question: Schema.String }),
  build: (config) =>
    Source.web({ urls: config.pages, every: "5 minutes" }).pipe(
      Stream.filterEffect(Clef.matches(config.question, { model: "clef-flash" })),
    ),
  destinations: (config) => [],   // optional
});

export default Watches.worker({ templates: [topicMonitor] });
```

```ts
const watch = yield* Watches.instantiate("topic-monitor", { pages: [pricingPage], question: "Is this a price change?" }, { name: "acme-pricing" });
```

The input is validated against the schema. Instantiating again with the same name and different input creates a new version of that instance.

## The client

`Watches` wraps the management API as Effects. Provide it with where the Worker is:

```ts
import { Effect, Stream } from "effect";
import { Destination, Watches } from "cf-watches";

const program = Effect.gen(function* () {
  const watch = yield* Watches.create({ name: "announcements", plan });
  const hook = yield* Watches.addDestination(watch.name, Destination.webhook("https://example.com/hooks"));
  console.log(hook.secret);   // whsec_...: what the receiver verifies signatures with
});

await Effect.runPromise(program.pipe(Effect.provide(Watches.client({ url: "https://<worker>", token }))));
```

From another Worker, pass a service binding's fetch so the call never leaves Cloudflare: `Watches.client({ url: "https://watches", token, fetch: env.WATCHES.fetch.bind(env.WATCHES) })`.

| Call | |
|---|---|
| `Watches.create({ name, plan })` | Create a plan-defined watch, or a new version if the name exists |
| `Watches.update(watch, { plan })` | Replace the plan |
| `Watches.instantiate(template, input, { name })` | Create or reconfigure a template instance |
| `Watches.list()`, `Watches.get(watch)` | |
| `Watches.pause(watch)`, `Watches.resume(watch)`, `Watches.remove(watch)` | Pausing releases the watch's sources |
| `Watches.addDestination(watch, destination)`, `Watches.removeDestination(id)` | |
| `Watches.events(watch, { cursor })` | A `Stream` of events: history after the cursor, then live |
| `Watches.replay(watch, { from, to, version })`, `Watches.replayStatus(id)` | |
| `Watches.label(watch, observationId, relevant)` | |
| `Watches.push(name, observation)` | Feed a custom source |
| `Watches.operatorSecret(url)` | The signing secret for a remote operator |
| `Watches.sync()` | Register code-defined watches after a deploy |

A watch can be named or addressed by id anywhere a `watch` argument appears. Failures are `WatchesError` with `status` and `message`. The same endpoints are listed as HTTP in the [repository README](../../README.md#api).

### Following events live

```ts
yield* Watches.events<Announcement>("announcements", { cursor: lastSeenSeq }).pipe(
  Stream.runForEach((event) => Effect.sync(() => render(event))),
);
```

Each event carries `seq`. Keep the last one you handled and pass it as `cursor` to resume. Without the client, request `GET /v1/watches/:id/events` with `Accept: text/event-stream`, or as a WebSocket upgrade; messages are `{ type: "event" | "event.updated", seq, event }`. An `event.updated` means an event you already have gained a corroborating observation.

## Receiving events

An event:

```ts
interface WatchEvent<A> {
  id: string;                  // stable: use it to discard repeats
  watchId: string; watchVersion: number;
  createdAt: string;
  observationIds: string[];    // what it rests on
  data: A;                     // whatever came out of the stream
  decision?: { score: number; label?: string; reason?: string };
}
```

A watch with no transforming steps emits the observation in compact form: `{ url, publishedAt, contentType, metadata, text, data }`.

A webhook is a `POST` of `{ "type": "watch.event", "event": { ... } }` with [Standard Webhooks](https://www.standardwebhooks.com) headers. Verify it before trusting it:

```ts
import { verifySignature } from "cf-watches";

export default {
  async fetch(request: Request, env: Env) {
    const body = await request.text();
    if (!(await verifySignature(env.WATCH_SECRET, request.headers, body))) return new Response("bad signature", { status: 401 });
    const { event } = JSON.parse(body);
    // request.headers.get("webhook-id") is the same on every retry of this delivery.
    return new Response("ok");
  },
};
```

`verifySignature` rejects a wrong signature and a timestamp more than five minutes old. Delivery is at-least-once, so make the handler safe to repeat. Answer with a 2xx within 15 seconds; anything else is retried.

## Feeding a source from outside

A custom source has no poller. Something of yours pushes observations in, and the watch does not know the difference. This is how anything Cloudflare cannot acquire itself gets in: a social network's API, a mailbox behind OAuth, a browser on your own machine.

Declare it with the shape of what you will push, and match on that shape:

```ts
Source.custom<{ author: string; text: string; isRepost?: boolean }>({
  name: "researchers",
  match: { contains: ["vulnerability", "CVE-"], where: Where.field("data.isRepost").ne(true) },
})
```

Then push to it by name:

```sh
curl -X POST https://<worker>/v1/push/researchers \
  -H "Authorization: Bearer $WATCHES_API_TOKEN" -H "content-type: application/json" \
  -d '{ "json": { "author": "researcher1", "text": "New vulnerability in libfoo" }, "itemKey": "post-123" }'
```

A browser you run yourself is the same thing. Push the page it rendered as HTML, and selectors work as they do for `Source.web`:

```ts
// On your own machine, on whatever schedule you like.
const page = await browser.newPage();
await page.goto(url);
await fetch(`${WATCHES_URL}/v1/push/my-browser`, {
  method: "POST",
  headers: { authorization: `Bearer ${WATCHES_API_TOKEN}`, "content-type": "application/json" },
  body: JSON.stringify({ itemKey: url, url, contentType: "text/html", body: await page.content() }),
});
```

| Field | |
|---|---|
| `body` or `json` | The content: raw text, or a JSON value. One is required. |
| `itemKey` | What identifies the item at its source. Defaults to a hash of the content, so pushing the same content twice is one observation. |
| `contentType` | Defaults to `application/json` for `json` and `text/plain` for `body`. Use `text/html` for a page. |
| `url`, `publishedAt`, `metadata` | Optional. `metadata.from` and `metadata.subject` are what `match.from` and `match.subject` check. |

Pushing to a name no watch declares is a 404. Watches cannot tell when whatever feeds a custom source has stopped: with no schedule there is nothing to go stale. If you want it scheduled, backed off and health-checked, use [`Source.browser`](#pages-with-no-api) to run the browser in Cloudflare instead, or put an HTTP endpoint in front of your connector and declare it as `Source.api`. A browser on your own machine is still the right choice when it needs to be you: your cookies, your network, a passkey.

Webhooks from third parties go to `POST /in/webhook/<name>` with no bearer token; declare `verify` on the source so they are authenticated by signature.

## Replay and labels

A replay runs the observations a watch's sources still retain through any version of the watch, and records what it would have emitted. It never delivers.

```ts
const { id } = yield* Watches.replay("announcements", { from: "2026-11-01", to: "2026-11-29", version: 2 });
const result = yield* Watches.replayStatus(id);   // poll until status is "complete"
```

The summary reports the outcome counts, tokens used, how the replay compares with what the watch did live (`newlyEmitted`, `noLongerEmitted`, ...), and how many observations were past retention.

Label observations to measure a watch instead of eyeballing it:

```ts
yield* Watches.label("announcements", observationId, true);   // it should have been emitted
```

Any replay over labelled observations also reports precision and recall. Replay two versions, or two thresholds, and compare. Labels can be set from a run's page in the dashboard too.

Code-defined watches can only be replayed with the code that is currently deployed.

## What a run records

Every observation that reaches a watch produces a run with one of four outcomes:

| Outcome | Means | Retried |
|---|---|---|
| `emitted` | At least one event came out | |
| `filtered` | A step decided there was nothing to emit. The reason names the step. | |
| `invalid` | A model's answer could not be used | No |
| `failed` | Something broke: a model was unreachable, an operator threw | Yes, from the last completed step |

Each run keeps a trace: for every step its name, whether the element passed, how long it took, tokens used, and what came out. `GET /v1/runs/:id` returns it, and the dashboard shows it. Steps built into the library and anything wrapped in `Watch.step` appear in the trace; a bare `Stream.map` does not.

## Testing your watches

Use Cloudflare's Vitest integration so tests run in the Workers runtime, and replace the two things that would otherwise leave it:

```ts
// test/worker.ts
export default Watches.worker({
  watches: [security],
  ai: () => async (model, input) => scripted(model, input),   // stands in for Workers AI
  vectors: () => inMemoryVectors,                             // stands in for Vectorize
});
export { ReplayWorkflow, SourceObject, WatchObject } from "cf-watches/worker";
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
| `WATCH` | Durable Object, class `WatchObject` | Yes | |
| `AI` | Workers AI, and the Web Search API | For model steps and `Source.search` | Model steps fail with a clear error; search sources report one |
| `REPLAY` | Workflow, class `ReplayWorkflow` | No | Replays run in the background of the request that started them |
| `VECTORS` | Vectorize, 1024 dimensions, cosine | No | Semantic deduplication is skipped |
| `BROWSER` | Browser Run | For `render: true` and `Source.browser` | Those sources report an error |
| `METRICS` | Analytics Engine | No | No per-run data points |
| `CF_VERSION_METADATA` | Version metadata | No | A deploy only makes a new watch version when its sources change |

Both Durable Object classes use SQLite storage (`new_sqlite_classes`).

| Secret or variable | |
|---|---|
| `WATCHES_API_TOKEN` | Bearer token for `/v1` and the dashboard. Without it both refuse every request. |
| `WATCHES_SIGNING_SECRET` | Root secret for outbound signatures. Without it webhooks cannot be delivered. |
| `WATCHES_AI_GATEWAY` | Optional. An AI Gateway id to route model calls through. |
| Anything named in `{ secret: "NAME" }`, `verify.secret` or a browser source's `secrets` | Read from the environment when used. Names beginning with `WATCHES_` cannot be given to a source. |

Queue consumers should use `max_batch_timeout: 0` so an observation is processed as soon as it is queued. The cron trigger should run every minute.
