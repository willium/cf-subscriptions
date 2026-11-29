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

## How it decides

```
Deadline, Variety and THR feeds   ┐
Google News search                │
007.com/news                      ├─▶ deduplicate
posts pushed to /v1/push/social   ┘
  ─▶ Clef-flash: is this about who plays Bond?
  ─▶ Clairic: { actor, claim, headline }
  ─▶ from a trusted outlet, names an actor, claim is "announced" or "reported"?
  ─▶ count distinct outlets reporting this actor over 48 hours
  ─▶ announced by the franchise, or reported by 2 or more?
  ─▶ BondTrader
```

The bot trusts where a story came from, not what it says. A claim counts as official only when it comes from 007.com or the `@007` account. The lists of official and trusted outlets are at the top of [`bond.ts`](src/watches/bond.ts).

| Signal | Belief | Most it will have at risk on that actor |
|---|---|---|
| Reported by 2 trusted outlets | 0.70 | 40% of $250 |
| Reported by 3 or more | 0.85 | 60% of $250 |
| Announced by the franchise | 0.97 | $250 |

The bot buys YES only when the ask is at least 0.10 below its belief, and only up to the limit, counting what it already holds. Every event gets a decision, including the ones where it does not trade, and each decision says why. The decision is kept in the bot's storage, is returned by `/bot/ledger`, and is stored on the event's delivery record, so the dashboard shows it next to the run that caused it.

The event id is the order's client id. If Watches retries a delivery, the bot returns the decision it already made and does not place a second order.

## What is stubbed

The exchange is outside Cloudflare, so the bot trades on a **paper exchange** kept in its own SQLite storage. The opening prices in [`exchange.ts`](src/exchange.ts) are made up. A fill does not move the price, which a real market would do within seconds of an announcement.

To trade for real, implement `Exchange` (`quote` and `buy`) with Kalshi's or Polymarket's API, read its keys from secrets, and pass `clientOrderId` through as the exchange's idempotency key. Nothing else changes.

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
