# Watches

**A product sketch for Cloudflare:** tell software when something relevant changes.

A watch reads sources, filters what it finds, and sends an event to an agent, Workflow, Queue, or webhook.

```text
Read → Filter → Act
```

Three examples:

- [Security](examples/security/README.md): investigate vulnerabilities that affect our dependencies.
- [Commerce](examples/no-api/README.md): detect price and order changes on pages without APIs.
- [News](examples/prediction-market/README.md): act after independent reports agree.

**Why Cloudflare?** Acquisition, models, durable state, and delivery can run on the same platform. Agents start only when useful work arrives.

**Main question:** is this a product, an Agents capability, or a Workflows trigger?

The prototype implements polling, filtering, retries, and replay. It has no live deployment validation or multi-tenancy.

[API sketch](packages/cf-watches/README.md) · [Architecture](docs/architecture.md) · [Business proposal](docs/business-model.md)
