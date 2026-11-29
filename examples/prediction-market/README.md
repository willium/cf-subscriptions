# The prediction market example

A basic prediction market bot built on [`cf-watches`](../../packages/cf-watches). A market asks who will be announced as the next James Bond. The watch reads the trade press, the franchise's own news page and posts from social accounts. When an actor is announced, or reported by two outlets the bot trusts, it wakes the bot, and the bot decides whether the price is worth buying at.

The bot spends nothing while nothing is happening. Clef-flash takes a cheap first look at each story, and only stories about casting Bond go on to Clairic.

| File | What it shows |
|---|---|
| [`src/watches/bond.ts`](src/watches/bond.ts) | The watch: four sources, then Clef-flash, Clairic, an outlet check and a count of distinct outlets |
| [`src/trader.ts`](src/trader.ts) | The bot: a Durable Object that turns a signal into a trade, or a recorded reason not to make one |
| [`src/policy.ts`](src/policy.ts) | How much the bot believes a signal and how much it stakes on it. Plain arithmetic. |
| [`src/exchange.ts`](src/exchange.ts) | The exchange interface, and the paper exchange used in its place |
| [`src/ledger.ts`](src/ledger.ts) | `GET /bot/ledger`: every decision and position |
| [`test/bot.test.ts`](test/bot.test.ts) | The announcement played out with scripted models |
| [`scripts/demo.ts`](scripts/demo.ts) | The same announcement, pushed to a running Worker with real models |

## The watch

From [`src/watches/bond.ts`](src/watches/bond.ts). Four sources go in. A `CastingSignal` comes out only when an actor has been announced, or reported by two outlets the bot trusts:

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

export default Watch.define("next-james-bond", {
  stream: Stream.mergeAll(sources, { concurrency: "unbounded" }).pipe(
    Watch.persist({ retention: "90 days" }),
    Watch.deduplicate(),

    // A cheap first look, so Clairic only reads stories about casting Bond.
    Stream.filterEffect(Clef.matches("Is this about which actor will play James Bond next?", { model: "clef-flash", threshold: 0.6, label: "about-bond-casting" })),

    // Who, and how firm the claim is.
    Stream.mapEffect(Clairic.extract(CastingNews)),

    // Deterministic from here on. Rumours, denials, stories that name nobody and untrusted outlets stop here.
    Stream.mapEffect(Watch.step("trusted-report-of-an-actor", attribute)),
    Stream.filter((report): report is Report => report !== false),

    // How many different outlets have reported this actor recently. Kept in the watch's Durable Object.
    Watch.count({ name: "outlets", key: (report: Report) => nameKey(report.actor), distinct: (report) => report.outlet, within: "48 hours" }),

    // Official, or corroborated. One outlet's exclusive is not enough to trade on.
    Stream.filterEffect(Watch.step("official-or-corroborated", ({ value, count }) => Effect.succeed(value.official || count >= 2))),

    Stream.map(({ value, count }): CastingSignal => ({
      actor: value.actor, official: value.official, outlets: count, outlet: value.outlet, headline: value.headline, url: value.url,
    })),
  ),

  // The bot is this Worker's own Durable Object. Watches hands it the signal and moves on.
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

The bot trusts where a story came from, not what it says. `attribute` works out the outlet from the account handle, the site's host, or for Google News the `" - Variety"` at the end of the title. It drops anything not on the list, and treats a claim as official only when the outlet is the franchise itself:

```ts
const officialOutlets = new Set(["007"]);
const trustedOutlets = new Set(["deadline", "variety", "hollywoodreporter", "thewrap", "reuters", "apnews", "bbc", "guardian", "theguardian", "empire", "puck"]);

const attribute = (news: CastingNews) =>
  Effect.map(Watch.observation, (observation): Report | false => {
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

From [`src/trader.ts`](src/trader.ts). Watches calls `onWatchEvent` on the bot's Durable Object for each signal:

```ts
export class BondTrader extends DurableObject<Env> {
  async onWatchEvent(event: WatchEvent<CastingSignal>): Promise<TradeDecision> {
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

Whatever `onWatchEvent` returns is kept on the event's delivery record, so the dashboard shows each decision next to the run that caused it.

| Signal | Belief | Most it will have at risk on that actor |
|---|---|---|
| Reported by 2 trusted outlets | 0.70 | 40% of $250 |
| Reported by 3 or more | 0.85 | 60% of $250 |
| Announced by the franchise | 0.97 | $250 |

The bot buys YES only when the ask is at least 0.10 below its belief, and only up to the limit, counting what it already holds. Every event gets a decision, including the ones where it does not trade, and each decision says why. `GET /bot/ledger` returns them all, with the positions.

## What is stubbed

The exchange is outside Cloudflare, so the bot trades on a **paper exchange** kept in its own SQLite storage. The opening prices in [`exchange.ts`](src/exchange.ts) are made up. A fill does not move the price, which a real market would do within seconds of an announcement.

To trade for real, implement this interface with Kalshi's or Polymarket's API, read its keys from secrets, and pass `clientOrderId` through as the exchange's idempotency key. Nothing else changes.

```ts
export interface Exchange {
  /** The current price of a YES contract on an outcome, from 0 to 1. Undefined if there is no such outcome. */
  quote(outcome: string): Promise<Quote | undefined>;
  /** A limit order for YES contracts. Fills at the ask if the ask is at or below the limit, otherwise not at all. */
  buy(order: { outcome: string; contracts: number; limit: number; clientOrderId: string }): Promise<Fill>;
}
```

Social posts arrive through a custom source, because Watches does not wrap X. Something you run follows the accounts you care about and pushes each post with the account's handle as `metadata.from`:

```sh
curl -X POST https://<worker>/v1/push/social \
  -H "Authorization: Bearer $WATCHES_API_TOKEN" -H "content-type: application/json" \
  -d '{ "json": { "text": "Callum Turner is James Bond." }, "metadata": { "from": "@007" }, "itemKey": "post-1" }'
```

That connector is also how the bot gets news faster than the one-minute feed polls.

## Deploy

```sh
wrangler login
wrangler d1 create bond-watches                     # put the database_id it prints in wrangler.jsonc
wrangler r2 bucket create bond-watches-observations
wrangler queues create bond-watches-process
wrangler queues create bond-watches-delivery
wrangler secret put WATCHES_API_TOKEN
wrangler secret put WATCHES_SIGNING_SECRET
wrangler deploy
curl -X POST https://<worker>/v1/sync -H "Authorization: Bearer $WATCHES_API_TOKEN"
```

Resource names start with `bond-`, so this can run in the same account as the security example.

## Try it

```sh
pnpm test                                                                  # scripted models, no account needed
WATCHES_URL=https://<worker> WATCHES_API_TOKEN=... bun scripts/demo.ts     # real models
curl https://<worker>/bot/ledger -H "Authorization: Bearer $WATCHES_API_TOKEN"
```

The test plays out an announcement. A fan blog's "sources say" is ignored. Deadline's exclusive is noted but not traded on. Variety's report makes two outlets, and the bot buys 555 contracts at 0.18. The franchise's announcement takes the position to the $250 limit, and later coverage gets a recorded skip. Replace the scripted model with real ones in the demo and see whether Clef and Clairic read the posts the same way.

Before relying on a change to the threshold or the trusted outlets, replay the last few weeks through it: `Watches.replay("next-james-bond", { version })` reports what it would have emitted, without waking the bot.

## Status

The example type-checks, bundles (`wrangler deploy --dry-run`), and passes its tests with scripted models. It has not been deployed, so Clef-flash and Clairic have not read real coverage.
