# The prediction market example

A prediction market example built on [`cf-subscriptions`](../../packages/cf-subscriptions).
It asks who will be announced as the next James Bond.

| Part | Responsibility |
|---|---|
| Sources | Read trade press, franchise news, and pushed social posts |
| Subscription | Emit after an official announcement or reports from two trusted outlets |
| Bot | Compare the signal with a price and existing position |
| Paper exchange | Simulate orders; no real trades occur |

The bot spends nothing while nothing is happening. Clef-flash takes a cheap first look at each story, and only stories about casting Bond go on to Clairic.

| File | What it shows |
|---|---|
| [`src/subscriptions/bond.ts`](src/subscriptions/bond.ts) | The subscription: four sources, then Clef-flash, Clairic, an outlet check and a count of distinct outlets |
| [`src/trader.ts`](src/trader.ts) | The bot: a Durable Object that turns a signal into a trade, or a recorded reason not to make one |
| [`src/policy.ts`](src/policy.ts) | How much the bot believes a signal and how much it stakes on it. Plain arithmetic. |
| [`src/exchange.ts`](src/exchange.ts) | The exchange interface, and the paper exchange used in its place |
| [`src/ledger.ts`](src/ledger.ts) | `GET /bot/ledger`: every decision and position |
| [`test/bot.test.ts`](test/bot.test.ts) | The announcement played out with scripted models |
| [`scripts/demo.ts`](scripts/demo.ts) | The same announcement, pushed to a running Worker with real models |

## The subscription

From [`src/subscriptions/bond.ts`](src/subscriptions/bond.ts). Four sources go in. A `CastingSignal` comes out only when an actor has been announced, or reported by two outlets the bot trusts:

```ts
const sources: ReadonlyArray<SourceStream> = [
  Source.rss({
    urls: ["https://deadline.com/feed/", "https://variety.com/feed/", "https://www.hollywoodreporter.com/feed/"],
    every: "1 minute",
    match: { contains: ["Bond", "007"] },
  }),
  Source.rss({ url: "https://news.google.com/rss/search?q=%22James+Bond%22+cast&hl=en-US&gl=US&ceid=US:en", every: "1 minute" }),
  Source.web({ url: "https://www.007.com/news/", every: "1 minute", match: { selector: "main" } }),
  // Posts from social accounts, pushed in by a connector you run. It sets metadata.from to the handle.
  Source.custom<{ text: string }>({ name: "social", match: { contains: ["Bond", "007"] } }),
];

export default Subscription.define("next-james-bond", {
  stream: Stream.mergeAll(sources, { concurrency: "unbounded" }).pipe(
    Subscription.persist({ retention: "90 days" }),
    Subscription.deduplicate(),

    // A cheap first look, so Clairic only reads stories about casting Bond.
    Stream.filterEffect(Clef.matches("Is this about which actor will play James Bond next?", { model: "clef-flash", threshold: 0.6, label: "about-bond-casting" })),

    // Who, and how firm the claim is.
    Stream.mapEffect(Clairic.extract(CastingNews)),

    // Deterministic from here on. Rumours, denials, stories that name nobody and untrusted outlets stop here.
    Stream.mapEffect(Subscription.step("trusted-report-of-an-actor", attribute)),
    Stream.filter((report): report is Report => report !== false),

    // How many different outlets have reported this actor recently. Kept in the subscription's Durable Object.
    Subscription.count({ name: "outlets", key: (report: Report) => nameKey(report.actor), distinct: (report) => report.outlet, within: "48 hours" }),

    // Official, or corroborated. One outlet's exclusive is not enough to trade on.
    Stream.filterEffect(Subscription.step("official-or-corroborated", ({ value, count }) => Effect.succeed(value.official || count >= 2))),

    Stream.map(({ value, count }): CastingSignal => ({
      actor: value.actor, official: value.official, outlets: count, outlet: value.outlet, headline: value.headline, url: value.url,
    })),
  ),

  // The bot is this Worker's own Durable Object. Subscriptions hands it the signal and moves on.
  destinations: [Destination.agent({ binding: "BondTrader", name: "next-james-bond" })],
});
```

Clairic fills in a schema, and each field's `description` is the instruction it follows:

```ts
export const CastingNews = Schema.Struct({
  actor: Schema.optional(Schema.String.annotate({ description: "Full name of the actor this says has been, or will be, cast as James Bond. ..." })),
  claim: Schema.Literals(["announced", "reported", "rumoured", "denied", "none"]).annotate({ description: "announced: the studio or producers have named the actor. reported: ..." }),
  headline: Schema.String.annotate({ description: "The headline, or the first sentence if there is none" }),
});
```

`attribute` checks source identity before accepting a claim:

- For social posts, use the account handle.
- For direct pages, use the host.
- For Google News, use the outlet suffix in the title, such as `" - Variety"`.
- Reject outlets outside the trusted list.
- Treat an announcement as official only when its outlet is the franchise.

This is an example attribution policy. It does not establish that all accepted reports are independent.

```ts
const officialOutlets = new Set(["007"]);
const trustedOutlets = new Set(["deadline", "variety", "hollywoodreporter", "thewrap", "reuters", "apnews", "bbc", "guardian", "theguardian", "empire", "puck"]);

const attribute = (news: CastingNews) =>
  Effect.map(Subscription.observation, (observation): Report | false => {
    if (!news.actor || (news.claim !== "announced" && news.claim !== "reported")) return false;
    const outlet = outletOf(observation);
    if (!officialOutlets.has(outlet) && !trustedOutlets.has(outlet)) return false;
    const official = news.claim === "announced" && officialOutlets.has(outlet);
    return { ...news, actor: news.actor, outlet, official, url: observation.url };
  });
```

## The bot

From [`src/policy.ts`](src/policy.ts). This turns a signal and a price into a trade, or into a reason not to make one:

```ts
export const belief = (signal: CastingSignal): number => {
  if (signal.official) return 0.97;
  if (signal.outlets >= 3) return 0.85;
  return 0.7;
};

export const plan = (signal: CastingSignal, quote: Quote | undefined, held: { readonly cost: number }): Plan => {
  const p = belief(signal);
  if (!quote) return { action: "skip", belief: p, reason: `No outcome for ${signal.actor} in this market` };

  const limit = Math.round((p - policy.minEdge) * 100) / 100;
  if (quote.ask > limit) return { action: "skip", belief: p, reason: `Ask ${quote.ask} leaves less than ${policy.minEdge} of edge on a belief of ${p}` };

  const budget = policy.maxStake * exposure(signal) - held.cost;
  const contracts = Math.floor(budget / quote.ask);
  if (contracts < 1) return { action: "skip", belief: p, reason: `Already holding $${held.cost.toFixed(2)} on ${quote.name}, as much as this signal justifies` };

  return { action: "buy", belief: p, contracts, limit, reason: `...` };
};
```

From [`src/trader.ts`](src/trader.ts). Subscriptions calls `onSubscriptionEvent` on the bot's Durable Object for each signal:

```ts
export class BondTrader extends DurableObject<Env> {
  async onSubscriptionEvent(event: SubscriptionEvent<CastingSignal>): Promise<TradeDecision> {
    // One event at a time, so two signals cannot both read the same position while one waits on the exchange.
    return this.ctx.blockConcurrencyWhile(async () => {
      // A retried delivery gets the decision already made.
      const known = this.decision(event.id);
      if (known) return known;

      const outcome = nameKey(event.data.actor);
      const next = plan(event.data, await this.exchange.quote(outcome), this.position(outcome));
      if (next.action === "buy") {
        // The event id is the order id, so the same order cannot fill twice.
        const fill = await this.exchange.buy({ outcome, contracts: next.contracts, limit: next.limit, clientOrderId: event.id });
        // ...
      }
      // ...record the decision and update the position in one transaction, then return the decision.
    });
  }
}
```

Whatever `onSubscriptionEvent` returns is kept on the event's delivery record, so the dashboard shows each decision next to the run that caused it.

| Signal | Belief | Most it will have at risk on that actor |
|---|---|---|
| Reported by 2 trusted outlets | 0.70 | 40% of $250 |
| Reported by 3 or more | 0.85 | 60% of $250 |
| Announced by the franchise | 0.97 | $250 |

- Buy YES only when the ask is at least 0.10 below the policy's assumed probability.
- Count existing holdings toward the position limit.
- Record a decision and reason for every event, including skipped trades.
- Return decisions and positions through `GET /bot/ledger`.

Probability values are policy constants, not calibrated estimates.

## What is stubbed

The exchange is outside Cloudflare, so the bot trades on a **paper exchange** kept in its own SQLite storage. The opening prices in [`exchange.ts`](src/exchange.ts) are made up. A fill does not move the price, which a real market would do within seconds of an announcement.

A real exchange adapter would need to:

- Implement the quote and order interface below.
- Read credentials from secrets.
- Map `clientOrderId` to the exchange's idempotency mechanism.
- Handle exchange-specific fills, retries, and reconciliation.

The paper adapter does not validate those behaviors.

```ts
export interface Exchange {
  /** The current price of a YES contract on an outcome, from 0 to 1. Undefined if there is no such outcome. */
  quote(outcome: string): Promise<Quote | undefined>;
  /** A limit order for YES contracts. Fills at the ask if the ask is at or below the limit, otherwise not at all. */
  buy(order: { outcome: string; contracts: number; limit: number; clientOrderId: string }): Promise<Fill>;
}
```

Social posts arrive through a custom source, because Subscriptions does not wrap X. Something you run follows the accounts you care about and pushes each post with the account's handle as `metadata.from`:

```sh
curl -X POST https://<worker>/v1/streams/social \
  -H "Authorization: Bearer $SUBSCRIPTIONS_API_TOKEN" -H "content-type: application/json" \
  -d '{ "json": { "text": "Callum Turner is James Bond." }, "metadata": { "from": "@007" }, "itemKey": "post-1" }'
```

That connector is also how the bot gets news faster than the one-minute feed polls.

## Deploy

```sh
wrangler login
wrangler d1 create bond-subscriptions                     # put the database_id it prints in wrangler.jsonc
wrangler r2 bucket create bond-subscriptions-observations
wrangler queues create bond-subscriptions-process
wrangler queues create bond-subscriptions-delivery
wrangler secret put SUBSCRIPTIONS_API_TOKEN
wrangler secret put SUBSCRIPTIONS_SIGNING_SECRET
wrangler deploy
curl -X POST https://<worker>/v1/sync -H "Authorization: Bearer $SUBSCRIPTIONS_API_TOKEN"
```

Resource names start with `bond-`, so this can run in the same account as the security example.

## Try it

```sh
pnpm test                                                                            # scripted models, no account needed
SUBSCRIPTIONS_URL=https://<worker> SUBSCRIPTIONS_API_TOKEN=... bun scripts/demo.ts   # real models
curl https://<worker>/bot/ledger -H "Authorization: Bearer $SUBSCRIPTIONS_API_TOKEN"
```

| Test input | Expected behavior |
|---|---|
| Fan blog speculation | Ignore the report |
| Deadline exclusive | Record evidence; do not trade |
| Variety corroboration | Reach two outlets; buy 555 paper contracts at 0.18 |
| Franchise announcement | Increase the position toward the $250 limit |
| Later coverage | Record a skip when the policy permits no more exposure |

The demo replaces scripted inference with real model calls.
It tests whether Clef and Clairic interpret the same inputs consistently.

Before relying on a change to the threshold or the trusted outlets, replay the last few weeks through it: `Subscriptions.replay("next-james-bond", { version })` reports what it would have emitted, without waking the bot.

## Status

The example type-checks, bundles (`wrangler deploy --dry-run`), and passes its tests with scripted models. It has not been deployed, so Clef-flash and Clairic have not read real coverage.
