# Subscribing to a stream on your own machine (`x.com` notifications)

An example built on [`cf-subscriptions`](../../packages/cf-subscriptions) showing how Cloudflare Subscriptions subscribes to something only a machine you own can see: your Mac, with `x.com` open in Playwright, serves each push notification as a stream, and Subscriptions connects to it.

```
x.com push (Mac Playwright browser)
  └─▶ bridge serves a stream            ws://localhost:8788/notifications
        └─▶ tunnel gives it a URL       wss://x-bridge.<your-domain>/notifications
              ▲
              │  Subscriptions connects, and stays connected while a subscription wants it
              │
        Source.websocket({ url })       one connection, shared
              ├─▶ x-breaking-news       → webhook
              ├─▶ x-security-tips       → Clairic extraction → webhook
              └─▶ runtime subscribers   → webhooks, agents, or live WebSocket/SSE
```

The Mac is not special. The bridge does not know about Cloudflare, holds no Cloudflare credentials and makes no requests: it accepts a WebSocket and writes messages to it. `Source.websocket` would read a public firehose the same way. Subscriptions owns everything after the connection: retention, deduplication, per-subscriber matching, Clef/Clairic evaluation, replay, and delivery.

| File | What it shows |
|---|---|
| [`src/source.ts`](src/source.ts) | The stream as a source: `Source.websocket({ url, headers, key })`, and the URL to change to your tunnel's |
| [`src/subscriptions/breaking.ts`](src/subscriptions/breaking.ts) | Code-defined subscription matching breaking-news accounts with Clef-flash |
| [`src/subscriptions/security.ts`](src/subscriptions/security.ts) | Second independent subscription reading the same stream, extracting CVE tips with Clairic |
| [`src/subscriptions/account.ts`](src/subscriptions/account.ts) | Template (`x-account-topic`) so apps or agents can subscribe to new accounts/questions at runtime |
| [`src/index.ts`](src/index.ts) | The Worker: `Subscriptions.worker({ subscriptions, templates })`. Nothing in it receives anything from the Mac |
| [`bridge/x-push.ts`](bridge/x-push.ts) | The local Mac Playwright script: hooks `window.Notification` and Service Worker `showNotification` on `x.com` |
| [`bridge/serve.ts`](bridge/serve.ts) | The serving half: a WebSocket endpoint that writes each notification to whoever is connected |
| [`src/signal.ts`](src/signal.ts) | The shape of a message (`XSignal`) and the notification parser, shared by the bridge and the Worker |
| [`scripts/simulate.ts`](scripts/simulate.ts) | Serves the same stream without a browser, and emits a few notifications once Subscriptions connects |
| [`test/fanout.test.ts`](test/fanout.test.ts) | One connection, fan-out, step-0 filtering, deduplication, and a live subscriber, in `workerd` |

## How the subscription behaves

- **Subscriptions connects, not the Mac.** Syncing the two code-defined subscriptions makes one connection to the bridge. A third subscriber created at runtime shares it.
- **Connected only while wanted.** Pause or remove every subscription that reads the stream and Subscriptions hangs up. Resume one and it connects again.
- **Zero polling.** The bridge listens for `x.com`'s own push notifications and writes one message the moment one arrives.
- **Per-subscriber matching at zero model cost.** When `@cloudflare` posts, `x-breaking-news` and `x-security-tips` drop it at step 0 (`match`) with 0 model calls, while a runtime `cf-launches` subscriber evaluates it.
- **Safe to replay.** Each message carries the notification's tag as `id`, and the source is declared with `key: "id"`. The bridge sends its last 50 messages to every new connection, which covers what Subscriptions missed across a drop; what it had already seen maps to the same observation and nothing runs twice.
- **Replayable history.** Every message is persisted in R2 + D1, so you can create a new subscription or adjust a prompt later and replay past notifications with no side effects.

What it does not do: if both the connection is down and more than 50 notifications arrive before it is back, the older ones are missed. And if the Mac is asleep, nothing is being observed at all; the source is reported as failing after three failed attempts to connect.

## Give the bridge a URL

Subscriptions can only connect to a public `wss://` URL, so the bridge needs a tunnel. Any tunnel works; with [Cloudflare Tunnel](https://developers.cloudflare.com/tunnel/):

1. Create a tunnel and give it a public hostname on a domain you have on Cloudflare, such as `x-bridge.example.com`, routed to `http://localhost:8788`.
2. Run its `cloudflared` connector on the Mac, beside the bridge.
3. Put the hostname in [`src/source.ts`](src/source.ts) as `X_BRIDGE_URL`.

A [Quick Tunnel](https://developers.cloudflare.com/tunnel/get-started/quick-tunnels/) (`cloudflared tunnel --url http://localhost:8788`) needs no account or domain, but its hostname changes every time it starts, so the URL in the source has to change with it.

The tunnel makes the bridge reachable by anyone, so the bridge requires an `Authorization` header. Choose a value, give it to the bridge as `X_BRIDGE_AUTHORIZATION`, and set the same value as a Worker secret of the same name. The source names the secret; the value is read when connecting and never stored.

## Deploy the Worker

```sh
wrangler login
wrangler d1 create subscriptions-x-push     # put the database_id it prints in wrangler.jsonc
wrangler r2 bucket create subscriptions-x-push
wrangler queues create subscriptions-x-push-process
wrangler queues create subscriptions-x-push-delivery
wrangler secret put SUBSCRIPTIONS_API_TOKEN
wrangler secret put SUBSCRIPTIONS_SIGNING_SECRET
wrangler secret put X_BRIDGE_AUTHORIZATION   # e.g. "Bearer <a long random string>"
wrangler deploy
curl -X POST https://<worker>/v1/sync -H "Authorization: Bearer $SUBSCRIPTIONS_API_TOKEN"
```

The sync registers the subscriptions, and that is when Subscriptions first connects to the bridge. If the bridge is not up yet, it keeps trying.

## Run the bridge

Install Playwright on your Mac (kept out of the Worker's dependencies) and start the bridge:

```sh
# One-time setup on your Mac
npm install playwright
npx playwright install chromium

# First run opens Chromium so you can sign into x.com and allow desktop notifications
X_BRIDGE_AUTHORIZATION="Bearer …" bun run bridge/x-push.ts

# Subsequent runs can reuse the saved ./.x-profile headlessly (if notifications remain active)
X_HEADLESS=1 X_BRIDGE_AUTHORIZATION="Bearer …" bun run bridge/x-push.ts
```

Or try the pipeline without a browser:

```sh
pnpm test                                                            # workerd tests with scripted models
X_BRIDGE_AUTHORIZATION="Bearer …" bun run scripts/simulate.ts        # serves the stream; emits once connected to
```

See whether Subscriptions is connected, and what has arrived:

```sh
curl https://<worker>/v1/sources -H "Authorization: Bearer $SUBSCRIPTIONS_API_TOKEN"
curl https://<worker>/v1/sources/<id> -H "Authorization: Bearer $SUBSCRIPTIONS_API_TOKEN"   # .connection
```

## Status

The Worker, the notification parser, the subscription to the stream, and multi-subscriber fan-out (including runtime template instantiation and live WebSocket streaming) type-check and pass tests in `workerd` (`pnpm test`) with scripted models and a stand-in for the bridge. [`bridge/serve.ts`](bridge/serve.ts) has been run locally under Bun and connected to by a WebSocket client. The whole path, a deployed Worker connecting through a tunnel to the bridge, has not been run. [`bridge/x-push.ts`](bridge/x-push.ts) has not been run against live `x.com` push notifications, and `x.com`'s notification payload format may vary over time.
