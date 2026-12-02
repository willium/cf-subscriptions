# The security example

This deployable Worker uses [`cf-subscriptions`](../../packages/cf-subscriptions) to watch software security sources. It includes a subscription, a configurable template, and an agent the subscription can wake.

| File | What it shows |
|---|---|
| [`src/index.ts`](src/index.ts) | The whole Worker: `Subscriptions.worker({ subscriptions, templates, operators })` |
| [`src/subscriptions/security.ts`](src/subscriptions/security.ts) | A code-defined subscription over an API, feeds, a page, email, a webhook and a custom source, through Clairic and Clef, to an agent |
| [`src/subscriptions/monitor.ts`](src/subscriptions/monitor.ts) | A template: deployed once, instantiated with data through the API |
| [`src/agent.ts`](src/agent.ts) | A Pi Durable harness with the one method a subscription calls to hand it work |
| [`src/dependencies.ts`](src/dependencies.ts) | The deterministic check that runs before any decision model |
| [`scripts/demo.ts`](scripts/demo.ts) | Creates a subscription over the API, changes it, and replays history through the change |
| [`wrangler.jsonc`](wrangler.jsonc) | Every binding Subscriptions uses, with a note on what each is for |

## How the example works

| Stage | Behavior | Why it matters |
|---|---|---|
| Acquire | Read advisory APIs, feeds, a vendor page, email, webhooks, and pushed reports | Combine sources with different delivery methods |
| Deduplicate | Identify repeated or similar reports | Avoid repeated investigations |
| Extract | Use Clairic to produce typed vulnerability fields | Convert reports to a common schema |
| Check dependencies | Apply the team's dependency list | Remove reports unrelated to the team |
| Decide | Use Clef to assess whether investigation is warranted | Start agent work only for relevant events |
| Deliver | Send the event and investigation prompt to the Pi agent | Separate detection from investigation |

The prompt asks the agent to assess exposure, propose a fix, and identify tests. It rules out merging and deploying. The example also shows how to configure a template and replay observations after changing the rules.

## Before you deploy

Edit [`src/subscriptions/security.ts`](src/subscriptions/security.ts):

- `Source.email({ inbox })` is `security@subscriptions.example`. Change it to an address on a domain you have pointed at this Worker with Email Routing, or remove the source.
- `Source.custom({ name: "researchers" })` only receives what you push to `/v1/push/researchers`. Remove it if you have nothing to feed it.
- The dependency list in [`src/dependencies.ts`](src/dependencies.ts) is written out by hand. Replace it with your own.

## Deploy

```sh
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
curl -X POST https://<worker>/v1/sync -H "Authorization: Bearer $SUBSCRIPTIONS_API_TOKEN"
```

To verify GitHub webhooks, also `wrangler secret put GITHUB_WEBHOOK_SECRET` and point a repository webhook at `https://<worker>/in/webhook/github`.

Open `https://<worker>/` and sign in with the API token. The first poll emits the five most recent advisories from the API, so there should be something to inspect within about a minute.

## Try it

```sh
# A subscription created, changed and replayed at runtime
SUBSCRIPTIONS_URL=https://<worker> SUBSCRIPTIONS_API_TOKEN=... bun scripts/demo.ts

# An instance of the template
curl -X POST https://<worker>/v1/templates/topic-monitor/instances \
  -H "Authorization: Bearer $SUBSCRIPTIONS_API_TOKEN" -H "content-type: application/json" \
  -d '{ "name": "cloudflare-launches", "input": { "pages": [], "feeds": ["https://blog.cloudflare.com/rss/"], "question": "Does this announce a new product?" } }'

# Something for the security subscription to find
curl -X POST https://<worker>/v1/push/researchers \
  -H "Authorization: Bearer $SUBSCRIPTIONS_API_TOKEN" -H "content-type: application/json" \
  -d '{ "json": { "author": "a-researcher", "text": "New vulnerability: RCE in express before 5.2.1 via crafted query strings" } }'
```

## Status

This example type-checks and bundles. It has not been deployed, so the model calls, Vectorize, Browser Run and the Pi agent have not run against the live services. The library's own behaviour is covered by its tests.
