/**
 * What the bot needs from a prediction market: a price, and a way to buy.
 *
 * The exchange is outside Cloudflare, so this example ships a paper exchange instead of a real
 * one. A Kalshi or Polymarket client implements the same two methods with that exchange's API,
 * its keys read from secrets, and passes `clientOrderId` through so a retried order is not
 * placed twice.
 */
export interface Exchange {
  /** The current price of a YES contract on an outcome, from 0 to 1. Undefined if there is no such outcome. */
  quote(outcome: string): Promise<Quote | undefined>;
  /** A limit order for YES contracts. Fills at the ask if the ask is at or below the limit, otherwise not at all. */
  buy(order: Order): Promise<Fill>;
}

export interface Quote {
  readonly outcome: string;
  readonly name: string;
  readonly bid: number;
  readonly ask: number;
}

export interface Order {
  readonly outcome: string;
  readonly contracts: number;
  readonly limit: number;
  /** The same id always means the same order. */
  readonly clientOrderId: string;
}

export interface Fill {
  readonly clientOrderId: string;
  readonly outcome: string;
  readonly contracts: number;
  readonly price: number;
}

/**
 * Made-up prices for a market on who is announced as the next James Bond. Each outcome pays $1
 * if that actor is announced, so its price reads as the market's probability.
 */
export const openingBook: ReadonlyArray<{ readonly name: string; readonly bid: number; readonly ask: number }> = [
  { name: "Aaron Taylor-Johnson", bid: 0.2, ask: 0.22 },
  { name: "Callum Turner", bid: 0.16, ask: 0.18 },
  { name: "Jacob Elordi", bid: 0.1, ask: 0.12 },
  { name: "Harris Dickinson", bid: 0.07, ask: 0.08 },
  { name: "Theo James", bid: 0.06, ask: 0.07 },
  { name: "Henry Cavill", bid: 0.04, ask: 0.05 },
];

/**
 * A paper exchange in the bot's own SQLite storage. Fills are instant and do not move the price,
 * which a real market would do within seconds of an announcement.
 */
export class PaperExchange implements Exchange {
  constructor(
    private readonly sql: SqlStorage,
    private readonly key: (name: string) => string,
  ) {
    sql.exec(`CREATE TABLE IF NOT EXISTS paper_book (outcome TEXT PRIMARY KEY, name TEXT NOT NULL, bid REAL NOT NULL, ask REAL NOT NULL)`);
    sql.exec(`CREATE TABLE IF NOT EXISTS paper_fills (client_order_id TEXT PRIMARY KEY, outcome TEXT NOT NULL, contracts INTEGER NOT NULL, price REAL NOT NULL, at TEXT NOT NULL)`);
    for (const entry of openingBook) {
      sql.exec(`INSERT OR IGNORE INTO paper_book (outcome, name, bid, ask) VALUES (?, ?, ?, ?)`, key(entry.name), entry.name, entry.bid, entry.ask);
    }
  }

  async quote(outcome: string): Promise<Quote | undefined> {
    const [row] = this.sql.exec<{ outcome: string; name: string; bid: number; ask: number }>(`SELECT * FROM paper_book WHERE outcome = ?`, outcome).toArray();
    return row;
  }

  async buy(order: Order): Promise<Fill> {
    const [previous] = this.sql
      .exec<{ outcome: string; contracts: number; price: number }>(`SELECT outcome, contracts, price FROM paper_fills WHERE client_order_id = ?`, order.clientOrderId)
      .toArray();
    if (previous) return { clientOrderId: order.clientOrderId, ...previous };

    const quote = await this.quote(order.outcome);
    const contracts = quote && quote.ask <= order.limit ? order.contracts : 0;
    const price = quote?.ask ?? 0;
    this.sql.exec(
      `INSERT INTO paper_fills (client_order_id, outcome, contracts, price, at) VALUES (?, ?, ?, ?, ?)`,
      order.clientOrderId, order.outcome, contracts, price, new Date().toISOString(),
    );
    return { clientOrderId: order.clientOrderId, outcome: order.outcome, contracts, price };
  }
}
