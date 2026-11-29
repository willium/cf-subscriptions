# Business proposal

**Hypothesis:** customers would pay for faster detection, reliable delivery, and retained evidence.
The repo demonstrates the processing model. It does not validate demand or implement billing.

## Who might pay?

| Customer | Example need | Likely value |
|---|---|---|
| Security and compliance teams | Detect advisories or policy changes | Reliable delivery, evidence, and replay |
| Commerce applications | Track prices, availability, and supplier orders | Structured changes from pages without APIs |
| News-driven applications | React to public announcements | Shorter detection delay and source attribution |
| Agent developers | Start work only when an event matters | Less repeated polling and model work |

These are candidate segments, not established customers.

## Possible paid features

| Feature | Customer benefit | Additional work |
|---|---|---|
| Shorter polling intervals | Detect changes sooner | Site consent, rate limits, and tier scheduling |
| Longer retention | Evaluate changes against more history | Retention controls and billing |
| Reserved model capacity | Reduce inference wait time | Capacity reservation and scheduling |
| Delivery capacity by tier | Reduce queue delay | Queue allocation and service targets |
| Shared public acquisition | Avoid repeated fetches across accounts | Tenant isolation and cross-account sharing |

Polling frequency is a major source of delay.
With uniformly timed changes, a 30-second interval adds about 15 seconds before processing on average.
Model calls, queues, and delivery add further delay.

## Site owners could set access terms

| Site choice | Proposed behavior |
|---|---|
| Disabled | Watches does not read the resource |
| Free | Check at the interval allowed by the site |
| Paid tiers | Charge subscribers for more frequent checks |
| Push | Notify subscribers of changes with explicit site consent |

Shared acquisition changes the pricing problem:

- One fetch could serve many subscribers.
- Per-request payment would not reflect the subscriber count.
- Per-subscriber pricing could pay the site while limiting origin traffic.

Web Bot Auth and existing payment infrastructure are possible building blocks.
Product availability, commercial terms, and suitability would need validation.
Identity alone does not grant permission to read a site.

## Proposed service rules

- Respect site access policies and crawl directives.
- Obtain consent before selling site change notifications.
- Give subscribers in the same tier equal delivery priority.
- Show site owners who subscribes and how revenue is calculated.
- Consider a free tier with checks measured in minutes.

## Decisions and evidence needed

| Question | Evidence to collect |
|---|---|
| Which segment has a recurring need? | Customer workflows and existing polling costs |
| What delay is acceptable? | Detection targets by use case |
| Can the service earn a margin? | Acquisition, inference, retention, and delivery costs |
| Will sites participate? | Site-owner interviews and access-policy trials |
| Does sharing materially reduce cost? | Overlap among customer sources and queries |

The repo shares sources within one deployment and records per-run metrics.
Cross-account sharing, site controls, paid tiers, and billing remain proposals.

[Overview](../README.md)
