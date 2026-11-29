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

- **A search result** is keyed by its URL, and only the URL is compared. The first run is a baseline. After that, a page that enters the results is an observation, and a snippet that changes wording is not.
- **The changelog** is read by the `json` Quick Action into `{ releases: [...] }` and keyed by `version`. `compare: ["version", "date", "title"]` stops the model's rewording of a summary from counting as a new release.
- **The pricing page and the portal** return arrays from a script. With `items: ""` and `key`, each element is an item, and `compare` names the fields that matter. Changing one plan's price produces one observation, and that observation's `previousId` points at the price before it.

## Turning a search into a watch at runtime

The template is deployed once. Each instance is one API call, with no deploy:

```sh
curl -X POST https://<worker>/v1/templates/web-search/instances \
  -H "Authorization: Bearer $WATCHES_API_TOKEN" -H "content-type: application/json" \
  -d '{ "name": "d1-outages", "input": { "queries": ["Cloudflare D1 outage"], "question": "Does this report a current outage?", "provider": "exa" } }'
```

A plan works as well, and a plan can carry a browser script as a string:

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

- `src/competitor.ts` points at `acme.example.com` and `hooks.example.com`. Replace them. Until you do, the browser sources report errors on the dashboard and every event goes to a placeholder webhook that fails.
- The selectors in `src/browser/pricing.ts` and `src/watches/portal.ts` are for a typical page. Adjust them to the real one. To check a script before it is a watch, run it once through the binding (`env.BROWSER.script(source, { library: "puppeteer" })`) or in a [Live View](https://developers.cloudflare.com/browser-run/features/live-view/) session.
- Remove `src/watches/portal.ts` from `src/index.ts` if you have no portal to read, or set `PARTNER_PORTAL_EMAIL` and `PARTNER_PORTAL_PASSWORD` with `wrangler secret put`.
- Make sure an [AI Gateway](https://developers.cloudflare.com/ai-gateway/) named `default` exists (or change `WATCHES_AI_GATEWAY`), with credits for the search providers.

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

Each check of a search source is one paid search per query at the provider's list price, so `every: "1 hour"` with three queries is 72 searches a day. Each check of a browser source is one Browser Run session, billed by browser time. The defaults are one hour for searches and 30 minutes for browser sources. Sources are shared, so ten watches asking the same query of the same provider still cost one search per check.

## Status

This example type-checks and bundles (`wrangler deploy --dry-run`). It has not been deployed. The Web Search and Browser Run calls are written against the types in `@cloudflare/workers-types` and Cloudflare's documentation, and they are tested against stand-ins in [`packages/cf-watches/test/cloudflare-sources.test.ts`](../../packages/cf-watches/test/cloudflare-sources.test.ts). They have not run against the live services.
