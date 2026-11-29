# Architecture

One Worker runs the prototype.

| Job | Cloudflare component |
|---|---|
| Read sources | Workers, Browser Run, Web Search, Email Routing |
| Keep source and watch state | Durable Objects |
| Process and retry | Queues |
| Store content and records | R2 and D1 |
| Extract and filter | Workers AI and Vectorize |
| Replay history | Workflows |

Sources share a poller within the deployment. Each observation runs through watch steps.
Delivery is at-least-once; receivers must deduplicate. Replay produces results without delivery.

**Unproven:** live service behavior, operating cost, and scale across tenants. External-service tests use stand-ins.

[Runtime code](../packages/cf-watches/src/runtime) · [Tests](../packages/cf-watches/test) · [Overview](../README.md)
