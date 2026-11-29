# Example: relevant security reports

**User intent:** “Investigate new vulnerabilities that affect our dependencies.”

The watch gathers reports and decides which ones warrant work. The agent investigates the resulting event.

## Example flow

| Stage | Prototype behavior | Purpose |
|---|---|---|
| Acquire | Read advisory APIs, feeds, a vendor page, email, webhooks, and pushed posts | Combine reports from several channels |
| Deduplicate | Identify repeated or similar reports | Avoid repeated investigations |
| Extract | Use Clairic to produce typed vulnerability fields | Normalize unstructured reports |
| Check context | Compare the package with a dependency list | Discard reports unrelated to the team |
| Decide | Use Clef to assess credibility and relevance | Select reports worth investigating |
| Deliver | Call the security agent with the event and investigation prompt | Start work with evidence attached |

The watch retains observations for 30 days. Several reports can contribute evidence to one event.

## What the agent receives

- The affected package and version ranges.
- A fixed version and severity, when available.
- A description of the vulnerability.
- References to the observations behind the event.
- Instructions to investigate and propose a change, without merging or deploying.

The agent accepts work durably. Watches records delivery; the agent owns the investigation after that handoff.

## Product questions

- Should agents declare their own subscriptions?
- Where should customer context, such as dependency lists, live?
- Should users see rejected reports and the reason for rejection?
- How should later evidence update an investigation already in progress?

## Code and limits

| Code | What to inspect |
|---|---|
| [Watch](src/watches/security.ts) | Source composition and processing order |
| [Agent handoff](src/agent.ts) | Durable acceptance of an event |
| [Dependency list](src/dependencies.ts) | Deterministic customer context |
| [Template](src/watches/monitor.ts) | User configuration of deployed logic |

The dependency list is a fixture. External researcher posts require a connector.
Live model calls and the Pi handoff remain unverified.

[Overview](../../README.md)
