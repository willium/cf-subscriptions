import { Subscriptions } from "cf-subscriptions/worker";
import { accountTopic } from "../src/subscriptions/account";
import breaking from "../src/subscriptions/breaking";
import security from "../src/subscriptions/security";

/** Records every scripted model call so tests can verify step-0 matching skips inference. */
export const modelCalls: Array<{ model: string; text: string }> = [];

async function ai(model: string, input: Record<string, unknown>): Promise<unknown> {
  const text = typeof input.state === "string" ? input.state : JSON.stringify(input.state);
  modelCalls.push({ model, text });

  if (model.endsWith("/clairic")) {
    const cve = /CVE-\d{4}-\d+/i.exec(text)?.[0];
    const product = /in\s+([a-z0-9._-]+)/i.exec(text)?.[1] ?? "unknown";
    const answer = (value: unknown) => ({ value, confidence: 0.92, span: [0, 4] });
    return {
      answers: {
        product: answer(product),
        ...(cve ? { cve: answer(cve) } : {}),
        summary: answer(text.slice(0, 120)),
      },
      usage: { input_tokens: 90 },
    };
  }

  // Clef-flash: pass concrete announcements and vulnerability reports, drop casual chatter.
  const noteworthy = /exclusive|confirms|announcing|launch|cve-|rce|exploited|vulnerability/i.test(text);
  return { answers: { q: { noul: noteworthy ? 0.92 : 0.15 } }, usage: { input_tokens: 30 } };
}

export default Subscriptions.worker({
  subscriptions: [breaking, security],
  templates: [accountTopic],
  ai: () => ai,
});
export { ReplayWorkflow, SourceObject, SubscriptionObject } from "cf-subscriptions/worker";
