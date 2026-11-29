# API sketch

A watch combines a source, a rule, and a destination. For example:

```ts
Watch.define("workers-news", {
  stream: Source.rss({ url: "https://blog.cloudflare.com/rss/" }).pipe(
    Stream.filter((entry) => /workers/i.test(entry.text)),
  ),
  destinations: [Destination.webhook("https://example.com/news")],
});
```

The prototype supports three forms:

- **Code:** custom logic, deployed with the Worker.
- **JSON plan:** watches created through an API.
- **Template:** deployed logic configured with user input.

**Decision:** which form should be the main product interface?

For implementation detail, see the [SDK](src/sdk), [types](src/core/types.ts), and [runtime](src/runtime).

[Overview](../../README.md)
