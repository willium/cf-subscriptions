# Security

“Investigate new vulnerabilities that affect our dependencies.”

```text
Advisories and reports → Extract vulnerability → Check dependencies → Notify agent
```

The watch handles detection. The agent handles investigation. Several sources can contribute evidence to one event.

**Product question:** should agents declare their own subscriptions?

Read the [watch](src/watches/security.ts) and [agent handoff](src/agent.ts).
The dependency list is a fixture. Live model calls and the Pi handoff remain unverified.

[Overview](../../README.md)
