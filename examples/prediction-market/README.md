# Corroborated news

“Act when independent reports confirm who will play James Bond.”

```text
Casting news → Trusted outlets → Corroboration → Paper trading bot
```

The watch waits for two trusted outlets within 48 hours, or an official announcement.
The bot records a buy or skip decision. Replay tests changed rules without calling the bot.

**Product question:** should evidence thresholds and time windows be built-in watch concepts?

Read the [watch](src/watches/bond.ts) and [bot](src/trader.ts).
Trades are simulated. Prices and probability assumptions are fixtures. Live deployment remains unverified.

[Overview](../../README.md)
