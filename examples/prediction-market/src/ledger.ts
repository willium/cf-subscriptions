import type { BondTrader } from "./trader";

/**
 * Adds one route of the bot's own to the Subscriptions Worker: `GET /bot/ledger`, every decision the
 * bot made and what it holds, behind the same bearer token as the API. Each decision is also kept
 * on the event's delivery record, so the dashboard shows it beside the run that caused it.
 */
export function withLedger<H extends ExportedHandler<any>>(subscriptions: H): H {
  return {
    ...subscriptions,
    async fetch(request: Request, env: Env, ctx: ExecutionContext) {
      if (new URL(request.url).pathname !== "/bot/ledger") return subscriptions.fetch!(request as never, env, ctx);
      if (!(await authorized(request, env))) return new Response("unauthorized", { status: 401 });
      const trader = env.BondTrader.getByName("next-james-bond") as DurableObjectStub<BondTrader>;
      return Response.json(await trader.ledger());
    },
  };
}

async function authorized(request: Request, env: Env): Promise<boolean> {
  const token = (env as { SUBSCRIPTIONS_API_TOKEN?: string }).SUBSCRIPTIONS_API_TOKEN;
  const given = request.headers.get("authorization")?.replace(/^Bearer /, "");
  if (!token || !given) return false;
  const [a, b] = await Promise.all([token, given].map((s) => crypto.subtle.digest("SHA-256", new TextEncoder().encode(s))));
  return crypto.subtle.timingSafeEqual(a!, b!);
}
