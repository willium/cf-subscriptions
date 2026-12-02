import type { Quote } from "./exchange";
import type { CastingSignal } from "./subscriptions/bond";

/**
 * How much the bot believes a signal, and how much it will stake on it. Deliberately plain: the
 * subscription has already done the reading, so what is left is arithmetic you can check by hand.
 */
export const policy = {
  /** Most the bot will have at risk on any one actor, in dollars. */
  maxStake: 250,
  /** Only buy when belief exceeds the price by at least this much. */
  minEdge: 0.1,
};

/** Probability that this actor is the one announced, given the signal. */
export const belief = (signal: CastingSignal): number => {
  if (signal.official) return 0.97;
  if (signal.outlets >= 3) return 0.85;
  return 0.7;
};

/** How much of `maxStake` a signal of this strength justifies. Official news gets all of it. */
const exposure = (signal: CastingSignal): number => (signal.official ? 1 : signal.outlets >= 3 ? 0.6 : 0.4);

export type Plan =
  | { readonly action: "buy"; readonly belief: number; readonly contracts: number; readonly limit: number; readonly reason: string }
  | { readonly action: "skip"; readonly belief: number; readonly reason: string };

/**
 * Buy YES on the actor if the price leaves enough edge, up to the exposure the signal justifies,
 * counting what is already held.
 */
export const plan = (signal: CastingSignal, quote: Quote | undefined, held: { readonly cost: number }): Plan => {
  const p = belief(signal);
  if (!quote) return { action: "skip", belief: p, reason: `No outcome for ${signal.actor} in this market` };

  const limit = Math.round((p - policy.minEdge) * 100) / 100;
  if (quote.ask > limit) return { action: "skip", belief: p, reason: `Ask ${quote.ask} leaves less than ${policy.minEdge} of edge on a belief of ${p}` };

  const budget = policy.maxStake * exposure(signal) - held.cost;
  const contracts = Math.floor(budget / quote.ask);
  if (contracts < 1) return { action: "skip", belief: p, reason: `Already holding $${held.cost.toFixed(2)} on ${quote.name}, as much as this signal justifies` };

  const why = signal.official ? `announced by ${signal.outlet}` : `reported by ${signal.outlets} outlets`;
  return { action: "buy", belief: p, contracts, limit, reason: `${quote.name} ${why}; ask ${quote.ask}, belief ${p}` };
};
