# API sketch

A watch combines sources, processing steps, and destinations.
This package explores that interface. It is not a commitment to a final product API.

## Example: detect relevant releases

```ts
import { Stream } from "effect";
import { Destination, Source, Watch } from "cf-watches";

Watch.define("workers-news", {
  stream: Source.rss({
    url: "https://blog.cloudflare.com/rss/",
    every: "5 minutes",
  }).pipe(
    Watch.deduplicate(),
    Stream.filter((entry) => /workers/i.test(entry.text)),
    Stream.map((entry) => ({ title: entry.data.title, url: entry.url })),
  ),
  destinations: [Destination.webhook("https://example.com/news")],
});
```

| Part | Meaning |
|---|---|
| `Source.rss` | Check the feed on a schedule |
| `Watch.deduplicate` | Discard content this watch has already seen |
| `Stream.filter` | Keep entries that mention Workers |
| `Stream.map` | Select the fields that the receiver needs |
| `Destination.webhook` | Deliver each emitted event through signed HTTP |

The first poll establishes a baseline. A source can use `backfill` to emit existing feed items.
An agent, Workflow, Queue, or service binding can replace the webhook destination.

## Three ways to define a watch

| Form | Example use | How it changes |
|---|---|---|
| Code | A security team writes custom dependency rules | Deploy code with the Worker |
| JSON plan | An application creates watches for each user | Send a management API request |
| Template | A user supplies pages and a question | Instantiate deployed logic with data |

All three use the same runtime.
Code uses Effect streams. JSON plans let API clients define watches without using Effect.
Plans can call managed steps, registered functions, or remote operators.

## Processing options

| Need | Prototype API |
|---|---|
| Read pages, feeds, APIs, search, or browsers | `Source.web`, `Source.rss`, `Source.api`, `Source.search`, `Source.browser` |
| Receive pushed content | `Source.email`, `Source.webhook`, `Source.custom` |
| Apply a deterministic rule | Stream filters or `Watch.where` |
| Extract typed fields | `Clairic.extract` or `Llm.extract` |
| Make a model-based decision | `Clef.matches` or `Llm.matches` |
| Compare or accumulate observations | `Watch.changed`, `Watch.count`, `Watch.scan` |
| Evaluate a changed watch | Replay retained observations without delivery |

## Constraints that affect the interface

- Each run processes one observation. Durable watch steps keep state across runs.
- Each output becomes an event. A filtered observation still has a run record.
- Delivery is at-least-once. Consumers must deduplicate repeated deliveries.
- Replay produces results without calling destinations.
- Code-defined watches replay with the currently deployed code.

## Questions for discussion

- Which form should be the main product interface?
- Which durable steps should be built in?
- How much custom code should a managed service accept?
- Should agents create subscriptions directly, or should applications manage them?

Implementation: [SDK](src/sdk), [types](src/core/types.ts), and [runtime](src/runtime).
See the [security example](../../examples/security/README.md) for a larger pipeline.

[Overview](../../README.md)
