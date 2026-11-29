# The security example

A deployable Worker built on [`cf-watches`](../../packages/cf-watches): the spec's software-security watch, a template, and an agent for the watch to wake.

| File | What it shows |
|---|---|
| [`src/index.ts`](src/index.ts) | The whole Worker: `Watches.worker({ watches, templates, operators })` |
| [`src/watches/security.ts`](src/watches/security.ts) | A code-defined watch over an API, feeds, a page, email, a webhook and a custom source, through Clairic and Clef, to an agent |
| [`src/watches/monitor.ts`](src/watches/monitor.ts) | A template: deployed once, instantiated with data through the API |
| [`src/agent.ts`](src/agent.ts) | A Pi Durable harness with the one method a watch calls to hand it work |
| [`src/dependencies.ts`](src/dependencies.ts) | The deterministic check that runs before any decision model |
| [`scripts/demo.ts`](scripts/demo.ts) | Creates a watch over the API, changes it, and replays history through the change |
| [`wrangler.jsonc`](wrangler.jsonc) | Every binding Watches uses, with a note on what each is for |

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

Edit [`src/watches/security.ts`](src/watches/security.ts):

- `Source.email({ inbox })` is `security@watches.example`. Change it to an address on a domain you have pointed at this Worker with Email Routing, or remove the source.
- `Source.custom({ name: "researchers" })` only receives what you push to `/v1/push/researchers`. Remove it if you have nothing to feed it.
- The dependency list in [`src/dependencies.ts`](src/dependencies.ts) is written out by hand. Replace it with your own.

## Deploy

```sh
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
curl -X POST https://<worker>/v1/sync -H "Authorization: Bearer $WATCHES_API_TOKEN"
```

To verify GitHub webhooks, also `wrangler secret put GITHUB_WEBHOOK_SECRET` and point a repository webhook at `https://<worker>/in/webhook/github`.

Open `https://<worker>/` and sign in with the API token. The first poll emits the five most recent advisories from the API, so there should be something to inspect within about a minute.

## Try it

```sh
# A watch created, changed and replayed at runtime
WATCHES_URL=https://<worker> WATCHES_API_TOKEN=... bun scripts/demo.ts

# An instance of the template
curl -X POST https://<worker>/v1/templates/topic-monitor/instances \
  -H "Authorization: Bearer $WATCHES_API_TOKEN" -H "content-type: application/json" \
  -d '{ "name": "cloudflare-launches", "input": { "pages": [], "feeds": ["https://blog.cloudflare.com/rss/"], "question": "Does this announce a new product?" } }'

# Something for the security watch to find
curl -X POST https://<worker>/v1/push/researchers \
  -H "Authorization: Bearer $WATCHES_API_TOKEN" -H "content-type: application/json" \
  -d '{ "json": { "author": "a-researcher", "text": "New vulnerability: RCE in express before 5.2.1 via crafted query strings" } }'
```

## Status

This example type-checks and bundles. It has not been deployed, so the model calls, Vectorize, Browser Run and the Pi agent have not run against the live services. The library's own behaviour is covered by its tests.
