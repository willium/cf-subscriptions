# Example: pages without APIs

**User intent:** “Tell me when a competitor changes prices or a supplier changes an order.”

A page can be useful even when it has no API or feed.
This example explores recurring acquisition through Web Search and Browser Run.

## Acquisition methods

| Scenario | How the watch reads it | What counts as a change |
|---|---|---|
| Competitor news | Repeat a web search | A new result URL |
| Changelog | Extract structured releases with a model | A new release or changed comparison field |
| Interactive pricing page | Select a region and billing period with Puppeteer | A plan's price or limits change |
| Supplier portal | Sign in and extract order rows | An order's relevant fields change |

## Distinguishing changes from noise

- The first check establishes a baseline.
- `key` identifies an item, such as a release version or order number.
- `compare` selects the fields that matter for change detection.
- Search results use the URL as identity. A rewritten snippet does not create a new observation.
- Changelog comparison excludes the model-generated summary, whose wording can vary between checks.

The news watch combines search results and releases, removes duplicates, and applies a relevance decision before delivery.
The pricing script reads fields directly without a model.

## Product questions

- Could Cloudflare offer a page subscription with explicit site-approved access?
- Who maintains scripts when page layouts change?
- How should users provide credentials and detect expired sessions?
- Which source checks can safely be shared across customers?
- How should cost and freshness be shown together?

## Cost and limits

| Factor | Implication |
|---|---|
| Search frequency | Three hourly queries make 72 searches per day |
| Browser checks | Each check uses browser time |
| Shared sources | Identical sources share acquisition within the deployment |
| Authenticated sources | Credentials and account-specific content need isolation |

URLs and selectors are placeholders. Live search and browser calls remain unverified.
Site consent and cross-account sharing are product proposals.

## Code

- [News watch](src/watches/news.ts): search and structured page extraction.
- [Pricing script](src/browser/pricing.ts): deterministic page interaction.
- [Portal watch](src/watches/portal.ts): authenticated acquisition.
- [Search template](src/watches/search.ts): user-supplied queries and questions.

[Overview](../../README.md)
