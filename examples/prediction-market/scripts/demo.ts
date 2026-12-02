/**
 * Plays out an announcement against a running Worker, as posts pushed to the `social` source,
 * then prints what the bot did. Real models read the posts, so the outcome is theirs to decide.
 *
 *   SUBSCRIPTIONS_URL=https://bond-subscriptions.<you>.workers.dev SUBSCRIPTIONS_API_TOKEN=... bun scripts/demo.ts
 */
import { Effect } from "effect";
import { Subscriptions } from "cf-subscriptions";

const url = process.env.SUBSCRIPTIONS_URL ?? "http://localhost:8787";
const token = process.env.SUBSCRIPTIONS_API_TOKEN ?? "";

const posts: ReadonlyArray<readonly [from: string, text: string]> = [
  ["@bondfanblog", "It is happening: Callum Turner set to play James Bond, sources say!"],
  ["@Deadline", "EXCLUSIVE: Callum Turner is in final talks to play James Bond in Denis Villeneuve's film, sources say."],
  ["@THR", "Henry Cavill on the Bond rumours: 'It's not me. I wish them well.'"],
  ["@Variety", "Callum Turner has been set as the next James Bond, according to multiple sources."],
  ["@007", "Callum Turner is James Bond. Production begins next year."],
];

interface Ledger {
  readonly decisions: ReadonlyArray<{ action: string; contracts: number; price: number | null; reason: string }>;
  readonly positions: ReadonlyArray<{ outcome: string; contracts: number; cost: number }>;
}

const program = Effect.gen(function* () {
  for (const [from, text] of posts) {
    yield* Subscriptions.push("social", { json: { text }, metadata: { from } });
    console.log(`${from}: ${text}`);
    // Give the subscription, and the bot if it is woken, time to finish before the next post.
    yield* Effect.sleep("4 seconds");
  }

  const ledger = yield* Effect.promise(async (): Promise<Ledger> => {
    const response = await fetch(`${url}/bot/ledger`, { headers: { authorization: `Bearer ${token}` } });
    return response.json();
  });

  console.log("\nDecisions, oldest first:");
  for (const d of [...ledger.decisions].reverse()) {
    console.log(`  ${d.action.padEnd(4)} ${String(d.contracts).padStart(5)} @ ${d.price ?? "-"}  ${d.reason}`);
  }
  console.log("\nPositions:");
  for (const p of ledger.positions) console.log(`  ${p.outcome}: ${p.contracts} contracts, $${p.cost.toFixed(2)}`);
  console.log(`\nEvery run, including the posts that did not wake the bot and why: ${url}/`);
});

Effect.runPromise(program.pipe(Effect.provide(Subscriptions.client({ url, token })))).catch((error) => {
  console.error(error);
  process.exit(1);
});
