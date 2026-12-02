# Local Mac push bridge (`x.com` notifications)

An example built on [`cf-subscriptions`](../../packages/cf-subscriptions) showing how a separate process running on a machine you own—like your Mac with `x.com` open in Playwright—dispatches live signals into Cloudflare Subscriptions as soon as push notifications arrive.

```
x.com push (Mac Playwright browser)
  └─▶ POST /v1/push/x-notifications       (one observation, event-driven)
        └─▶ R2 + D1 + Queue (Cloudflare)
              ├─▶ x-breaking-news         → webhook
              ├─▶ x-security-tips         → Clairic extraction → webhook
              └─▶ runtime subscribers     → webhooks, agents, or live WebSocket/SSE
```

Your Mac process owns **only acquisition** (using your logged-in browser session and push notifications). Cloudflare Subscriptions owns snapshot retention, deduplication, per-subscriber matching, Clef/Clairic evaluation, replay, and delivery. Adding or changing downstream subscribers happens on Cloudflare without touching or restarting your Mac script.

| File | What it shows |
|---|---|
| [`bridge/x-push.ts`](bridge/x-push.ts) | The local Mac Playwright script: hooks `window.Notification` and Service Worker `showNotification` on `x.com` and pushes each notification immediately |
| [`src/signal.ts`](src/signal.ts) | Shared notification parser (`extractHandle`, `toPushPayload`) used by both the bridge and tests |
| [`src/subscriptions/breaking.ts`](src/subscriptions/breaking.ts) | Code-defined subscription matching breaking-news accounts with Clef-flash |
| [`src/subscriptions/security.ts`](src/subscriptions/security.ts) | Second independent subscription consuming the same `x-notifications` source, extracting CVE tips with Clairic |
| [`src/subscriptions/account.ts`](src/subscriptions/account.ts) | Template (`x-account-topic`) so apps or agents can subscribe to new accounts/questions at runtime |
| [`src/index.ts`](src/index.ts) | The Worker: `Subscriptions.worker({ subscriptions, templates })` |
| [`scripts/simulate.ts`](scripts/simulate.ts) | Simulates Mac push notifications against a running Worker without launching a browser |
| [`test/fanout.test.ts`](test/fanout.test.ts) | End-to-end fan-out, step-0 filtering, deduplication, and live WebSocket test in `workerd` |

## Why one push fans out cleanly

- **Zero polling on your Mac:** the bridge listens for `x.com`'s own browser push notifications and fires one `POST /v1/push/x-notifications` the moment one arrives.
- **Per-subscriber matching at zero model cost:** `toPushPayload` sets `metadata.from` to the `@handle`. When `@cloudflare` posts, `x-breaking-news` and `x-security-tips` drop it at step 0 (`match`) with 0 model calls, while a runtime `cf-launches` subscriber evaluates it.
- **Idempotent retries:** each notification's `tag` (or tweet URL) is sent as `itemKey`, so duplicate pushes map to the same observation ID and never re-run models or re-emit events.
- **Replayable history:** every pushed notification is persisted in R2 + D1, so you can create a new subscription or adjust a prompt later and replay past notifications with no side effects.

## Scoped credentials (optional)

`/v1/push/x-notifications` uses `SUBSCRIPTIONS_API_TOKEN`. If you prefer a write-only credential on your Mac that can *only* push to this one source (and cannot manage subscriptions), swap `Source.custom({ name: "x-notifications" })` for:

```ts
Source.webhook<XSignal>({
  name: "x-notifications",
  verify: { scheme: "token", secret: "X_BRIDGE_TOKEN" },
})
```

and POST from [`bridge/x-push.ts`](bridge/x-push.ts) to `/in/webhook/x-notifications` with `Authorization: Bearer $X_BRIDGE_TOKEN` and an `Idempotency-Key` header.

## Deploy the Worker

```sh
wrangler login
wrangler d1 create subscriptions-x-push     # put the database_id it prints in wrangler.jsonc
wrangler r2 bucket create subscriptions-x-push
wrangler queues create subscriptions-x-push-process
wrangler queues create subscriptions-x-push-delivery
wrangler secret put SUBSCRIPTIONS_API_TOKEN
wrangler secret put SUBSCRIPTIONS_SIGNING_SECRET
wrangler deploy
curl -X POST https://<worker>/v1/sync -H "Authorization: Bearer $SUBSCRIPTIONS_API_TOKEN"
```

## Run the local Mac bridge

Install Playwright on your Mac (kept out of the Worker's dependencies) and start the bridge:

```sh
# One-time setup on your Mac
npm install playwright
npx playwright install chromium

# First run opens Chromium so you can sign into x.com and allow desktop notifications
SUBSCRIPTIONS_URL=https://<worker> SUBSCRIPTIONS_API_TOKEN=... bun run bridge/x-push.ts

# Subsequent runs can reuse the saved ./.x-profile headlessly (if notifications remain active)
X_HEADLESS=1 SUBSCRIPTIONS_URL=https://<worker> SUBSCRIPTIONS_API_TOKEN=... bun run bridge/x-push.ts
```

Or test the whole pipeline without a browser:

```sh
pnpm test                                                                            # workerd tests with scripted models
SUBSCRIPTIONS_URL=https://<worker> SUBSCRIPTIONS_API_TOKEN=... bun run scripts/simulate.ts
```

## Status

The Worker, signal parser, and multi-subscriber fan-out (including runtime template instantiation and live WebSocket streaming) type-check and pass tests in `workerd` (`pnpm test`) with scripted models. [`bridge/x-push.ts`](bridge/x-push.ts) is a reference local connector and has not been run against live `x.com` push notifications; note that `x.com`'s notification payload format may vary over time.
