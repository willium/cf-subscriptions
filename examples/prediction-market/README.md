# Example: corroborated news

**User intent:** “Act when independent reports confirm who will play James Bond.”

The watch collects evidence over time. A separate bot decides whether to act.
The example uses a paper exchange and places no real orders.

## Example flow

| Stage | Rule | Result |
|---|---|---|
| Read | Collect feeds, pages, and pushed social posts | Observations with source metadata |
| Extract | Identify the actor and type of claim | Structured casting report |
| Attribute | Check the outlet against trusted sources | Reject unsupported sources, rumors, and denials |
| Corroborate | Count distinct outlets within 48 hours | Emit after two trusted outlets or an official announcement |
| Act | Compare the signal with a paper price and existing position | Record a buy or skip decision |

One outlet repeating a claim does not satisfy the two-outlet threshold.
The watch uses durable state to count reports across runs.

## Example action policy

| Signal | Assumed probability | Maximum position cost |
|---|---|---|
| Two trusted outlets | 0.70 | $100 |
| Three or more trusted outlets | 0.85 | $150 |
| Official announcement | 0.97 | $250 |

- The bot buys only when the ask is at least 0.10 below its assumed probability.
- Existing holdings count toward the position limit.
- The event ID identifies an order and prevents repeated fills in the paper exchange.
- Each event gets a recorded decision, including a reason to skip.
- Replay evaluates changed watch rules without calling the bot.

The probability values are policy constants, not calibrated estimates.
Prices are fixtures, and simulated fills do not move the market.

## Product questions

- Should evidence thresholds and time windows be built-in watch concepts?
- How should users distinguish independent evidence from repeated coverage?
- Should a delayed event expire before delivery?
- What information does a consumer need to audit an action?

## Code and limits

| Code | What to inspect |
|---|---|
| [Watch](src/watches/bond.ts) | Attribution, filtering, and durable corroboration |
| [Policy](src/policy.ts) | Explicit action rules after extraction |
| [Bot](src/trader.ts) | Event deduplication and decision records |
| [Exchange](src/exchange.ts) | Boundary to an external action system |

Social posts need an external connector. Tests use scripted models.
Live models, a real exchange adapter, and deployment remain unverified.

[Overview](../../README.md)
