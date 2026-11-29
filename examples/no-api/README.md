# Watching things that have no API

A Worker built on [`cf-watches`](../../packages/cf-watches) whose sources have neither an API nor a feed. It covers the open web through Cloudflare's [Web Search API](https://developers.cloudflare.com/web-search/), and pages that need a browser through [Browser Run](https://developers.cloudflare.com/browser-run/).

| File | Source | What it shows |
|---|---|---|
| [`src/watches/news.ts`](src/watches/news.ts) | `Source.search`, `Source.browser` with `extract` | Three standing queries about a competitor, plus its changelog read into releases by Browser Run's model, all filtered by Clef-flash |
| [`src/watches/pricing.ts`](src/watches/pricing.ts) | `Source.browser` with `script` | A pricing page that shows prices only after a region and a billing period are chosen. Each plan whose price or limits change becomes an event. No model is used. |
| [`src/browser/pricing.ts`](src/browser/pricing.ts) | | The Puppeteer function that does the clicking |
| [`src/watches/portal.ts`](src/watches/portal.ts) | `Source.browser` with `script` and `secrets` | A supplier portal behind a login. Orders that ship, slip or are cancelled become events. |
| [`src/watches/search.ts`](src/watches/search.ts) | `Source.search` | A template that turns any query and question into a watch at runtime |

## How each one decides what is new

| Source | Item identity | Comparison | Initial behavior |
|---|---|---|---|
| Search | Result URL | URL only; snippet wording does not count | Establish a baseline |
| Changelog | Release `version` | `version`, `date`, and `title`; exclude generated summary | Establish a baseline |
| Pricing or portal script | Field named by `key` in each array item | Fields named by `compare` | Establish a baseline |

Use `items: ""` for browser arrays. Each changed plan produces one observation, with `previousId` pointing to the previous observation for that item.

## Turning a search into a watch at runtime

Deploy the template once. Each instance takes one API call and no new deployment:

```sh
curl -X POST https://<worker>/v1/templates/web-search/instances \
  -H "Authorization: Bearer $WATCHES_API_TOKEN" -H "content-type: application/json" \
  -d '{ "name": "d1-outages", "input": { "queries": ["Cloudflare D1 outage"], "question": "Does this report a current outage?", "provider": "exa" } }'
```

You can also use a plan, passing the browser script as a string:

```ts
const plan = pipe(
  Plan.from(
    Source.search({ query: "Acme Cloud pricing", every: "1 hour" }),
    Source.browser({ url: "https://acme.example.com/status", script: "async ({ page, url }) => { await page.goto(url); return page.$eval('h1', (h) => h.textContent); }" }),
  ),
  Plan.filter(Decide.model("clef", { question: "Is this news about Acme's prices or availability?", threshold: 0.8 })),
);
yield* Watches.create({ name: "acme-status", plan });
```

## Before you deploy

| Configuration | Required change |
|---|---|
| [Competitor settings](src/competitor.ts) | Replace `acme.example.com` and `hooks.example.com`; placeholder acquisition and delivery will fail |
| Pricing and portal selectors | Match the real page; test the script before scheduling it |
| Portal credentials | Set `PARTNER_PORTAL_EMAIL` and `PARTNER_PORTAL_PASSWORD`, or remove the portal watch from `src/index.ts` |
| AI Gateway | Configure `default` with search credits, or change `WATCHES_AI_GATEWAY` |

A script can be checked through `env.BROWSER.script(source, { library: "puppeteer" })` or a [Live View](https://developers.cloudflare.com/browser-run/features/live-view/) session.

## Deploy

```sh
wrangler login
wrangler d1 create watches-no-api                # put the database_id it prints in wrangler.jsonc
wrangler r2 bucket create watches-no-api
wrangler queues create watches-no-api-process
wrangler queues create watches-no-api-delivery
wrangler secret put WATCHES_API_TOKEN
wrangler secret put WATCHES_SIGNING_SECRET
wrangler deploy
curl -X POST https://<worker>/v1/sync -H "Authorization: Bearer $WATCHES_API_TOKEN"
```

## Cost

| Source | Unit of acquisition | Default interval |
|---|---|---|
| Search | One paid search per query per check | One hour |
| Browser | One Browser Run session per check, billed by browser time | Thirty minutes |

- Three hourly queries produce 72 searches per day.
- Identical source definitions share acquisition within the deployment.
- Ten watches using the same query and provider still make one search per shared check.

## Status

This example type-checks and bundles (`wrangler deploy --dry-run`). It has not been deployed. The Web Search and Browser Run calls are written against the types in `@cloudflare/workers-types` and Cloudflare's documentation, and they are tested against stand-ins in [`packages/cf-watches/test/cloudflare-sources.test.ts`](../../packages/cf-watches/test/cloudflare-sources.test.ts). They have not run against the live services.
