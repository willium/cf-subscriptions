import { DurableObject } from "cloudflare:workers";
import type { SubscriptionEvent } from "cf-subscriptions";
import { type Exchange, PaperExchange } from "./exchange";
import { nameKey } from "./names";
import { plan } from "./policy";
import type { CastingSignal } from "./subscriptions/bond";

export interface TradeDecision {
  readonly eventId: string;
  readonly at: string;
  readonly actor: string;
  readonly action: "buy" | "skip";
  readonly belief: number;
  readonly reason: string;
  readonly contracts: number;
  readonly price: number | null;
}

/**
 * The bot. One Durable Object per market, so its positions and decisions live in one place and
 * its events are handled one at a time.
 *
 * It is not part of Subscriptions. The subscription decides that something happened; this decides what that
 * is worth, and records why, for every event, whether it traded or not.
 */
export class BondTrader extends DurableObject<Env> {
  private readonly exchange: Exchange;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    const sql = ctx.storage.sql;
    sql.exec(`CREATE TABLE IF NOT EXISTS decisions (
      event_id TEXT PRIMARY KEY, at TEXT NOT NULL, actor TEXT NOT NULL, action TEXT NOT NULL,
      belief REAL NOT NULL, reason TEXT NOT NULL, contracts INTEGER NOT NULL, price REAL
    )`);
    sql.exec(`CREATE TABLE IF NOT EXISTS positions (outcome TEXT PRIMARY KEY, contracts INTEGER NOT NULL, cost REAL NOT NULL)`);
    this.exchange = new PaperExchange(sql, nameKey);
  }

  /**
   * Called by Subscriptions for each event. The event id is the idempotency key: a retried delivery gets
   * the decision already made, and the order id derived from it cannot fill twice.
   *
   * `blockConcurrencyWhile` keeps two events from reading the same position while one of them waits
   * on the exchange, which with a real exchange is a network call.
   */
  async onSubscriptionEvent(event: SubscriptionEvent<CastingSignal>): Promise<TradeDecision> {
    return this.ctx.blockConcurrencyWhile(async () => {
      const known = this.decision(event.id);
      if (known) return known;

      const signal = event.data;
      const outcome = nameKey(signal.actor);
      const quote = await this.exchange.quote(outcome);
      const held = this.position(outcome);
      const next = plan(signal, quote, held);

      let contracts = 0;
      let price: number | null = null;
      let reason = next.reason;
      if (next.action === "buy") {
        const fill = await this.exchange.buy({ outcome, contracts: next.contracts, limit: next.limit, clientOrderId: event.id });
        contracts = fill.contracts;
        price = fill.price;
        if (contracts === 0) reason = `${reason}; not filled at a limit of ${next.limit}`;
      }

      const decision: TradeDecision = { eventId: event.id, at: new Date().toISOString(), actor: signal.actor, action: contracts > 0 ? "buy" : "skip", belief: next.belief, reason, contracts, price };
      this.ctx.storage.transactionSync(() => {
        const sql = this.ctx.storage.sql;
        sql.exec(
          `INSERT INTO decisions (event_id, at, actor, action, belief, reason, contracts, price) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
          decision.eventId, decision.at, decision.actor, decision.action, decision.belief, decision.reason, decision.contracts, decision.price,
        );
        if (contracts > 0) {
          sql.exec(
            `INSERT INTO positions (outcome, contracts, cost) VALUES (?, ?, ?)
             ON CONFLICT (outcome) DO UPDATE SET contracts = contracts + excluded.contracts, cost = cost + excluded.cost`,
            outcome, contracts, contracts * price!,
          );
        }
      });
      return decision;
    });
  }

  /** Every decision, newest first, and what is held. */
  async ledger(): Promise<{ decisions: Array<TradeDecision>; positions: Array<{ outcome: string; contracts: number; cost: number }> }> {
    const sql = this.ctx.storage.sql;
    return {
      decisions: sql.exec(`SELECT * FROM decisions ORDER BY at DESC`).toArray().map(toDecision),
      positions: sql.exec<{ outcome: string; contracts: number; cost: number }>(`SELECT * FROM positions ORDER BY cost DESC`).toArray(),
    };
  }

  private decision(eventId: string): TradeDecision | undefined {
    const [row] = this.ctx.storage.sql.exec(`SELECT * FROM decisions WHERE event_id = ?`, eventId).toArray();
    return row ? toDecision(row) : undefined;
  }

  private position(outcome: string): { contracts: number; cost: number } {
    const [row] = this.ctx.storage.sql.exec<{ contracts: number; cost: number }>(`SELECT contracts, cost FROM positions WHERE outcome = ?`, outcome).toArray();
    return row ?? { contracts: 0, cost: 0 };
  }
}

const toDecision = (row: Record<string, SqlStorageValue>): TradeDecision => ({
  eventId: String(row.event_id),
  at: String(row.at),
  actor: String(row.actor),
  action: row.action === "buy" ? "buy" : "skip",
  belief: Number(row.belief),
  reason: String(row.reason),
  contracts: Number(row.contracts),
  price: row.price === null ? null : Number(row.price),
});
