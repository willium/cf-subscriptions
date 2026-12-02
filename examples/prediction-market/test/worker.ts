import { Subscriptions } from "cf-subscriptions/worker";
import { withLedger } from "../src/ledger";
import bond from "../src/subscriptions/bond";

/** Stands in for Workers AI: Clef-flash and Clairic answer from keywords in the text. */
export const calls: Array<{ model: string; text: string }> = [];

const actors = ["Aaron Taylor-Johnson", "Callum Turner", "Jacob Elordi", "Harris Dickinson", "Theo James", "Henry Cavill", "Tom Holland"];

async function ai(model: string, input: Record<string, unknown>): Promise<unknown> {
  const text = String(input.state);
  calls.push({ model, text });
  if (model.endsWith("/clef-flash")) return { answers: { q: { noul: /bond|007/i.test(text) ? 0.9 : 0.1 } } };

  const actor = actors.find((name) => text.includes(name));
  const claim = /not me|denies/i.test(text) ? "denied" : /dream|odds|rumou?r/i.test(text) ? "rumoured" : /sources|final talks|set to/i.test(text) ? "reported" : /is james bond|announce/i.test(text) ? "announced" : "none";
  const answer = (value: unknown) => ({ value, confidence: 0.9, span: [0, 4] });
  return {
    answers: { ...(actor ? { actor: answer(actor) } : {}), claim: answer(claim), headline: answer(text.slice(0, 80)) },
    usage: { input_tokens: 100 },
  };
}

export default withLedger(Subscriptions.worker({ subscriptions: [bond], ai: () => ai }));
export { ReplayWorkflow, SourceObject, SubscriptionObject } from "cf-subscriptions/worker";
export { BondTrader } from "../src/trader";
