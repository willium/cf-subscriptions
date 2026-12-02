/**
 * Creates a subscription at runtime, feeds it, changes it, and replays history through the change.
 * No deploy happens anywhere in this file.
 *
 *   SUBSCRIPTIONS_URL=https://subscriptions.<you>.workers.dev SUBSCRIPTIONS_API_TOKEN=... bun scripts/demo.ts
 *
 * Set DEMO_WEBHOOK_URL to have events delivered somewhere you can see them.
 */
import { Effect, pipe } from "effect";
import { Destination, Plan, Source, Subscriptions, Where } from "cf-subscriptions";

const url = process.env.SUBSCRIPTIONS_URL ?? "http://localhost:8787";
const token = process.env.SUBSCRIPTIONS_API_TOKEN ?? "";
const webhook = process.env.DEMO_WEBHOOK_URL;

const newswire = Source.custom({ name: "newswire" });
const feed = Source.rss({ url: "https://blog.cloudflare.com/rss/", every: "5 minutes", backfill: 3 });

// Version 1: anything that mentions a launch.
const first = pipe(
  Plan.from(newswire, feed),
  Plan.retain("14 days"),
  Plan.deduplicate(),
  Plan.filter(Where.field("text").matches("launch|announc|introduc"), "mentions-a-launch"),
);

// Version 2: launches, but not ones about pricing.
const second = pipe(
  Plan.from(newswire, feed),
  Plan.retain("14 days"),
  Plan.deduplicate(),
  Plan.filter(Where.field("text").matches("launch|announc|introduc"), "mentions-a-launch"),
  Plan.filter(Where.not(Where.field("text").contains("pricing")), "not-about-pricing"),
);

const stories = [
  "Acme announces a new region in Lisbon",
  "Acme quarterly results beat expectations",
  "Acme introduces usage-based pricing for storage",
  "Acme launches a durable agent runtime",
  "Acme hires a new head of design",
  "Acme announces a new region in Lisbon",
];

const program = Effect.gen(function* () {
  const sub = yield* Subscriptions.create({ name: "product-news", plan: first });
  console.log(`created ${sub.name}, version ${sub.version}`);

  if (webhook) {
    const destination = yield* Subscriptions.addDestination(sub.name, Destination.webhook(webhook));
    console.log(`delivering to ${webhook}; verify with ${destination.secret}`);
  }

  const pushed: Array<string> = [];
  for (const body of stories) {
    const result = yield* Subscriptions.push("newswire", { body });
    pushed.push(result.observationIds[0]!);
  }
  console.log(`pushed ${stories.length} stories, one of them twice`);
  yield* Effect.sleep("3 seconds");

  // Say which of them the subscription should have caught.
  yield* Subscriptions.label(sub.name, pushed[0]!, true);
  yield* Subscriptions.label(sub.name, pushed[1]!, false);
  yield* Subscriptions.label(sub.name, pushed[2]!, false);
  yield* Subscriptions.label(sub.name, pushed[3]!, true);
  yield* Subscriptions.label(sub.name, pushed[4]!, false);

  const changed = yield* Subscriptions.update(sub.name, { plan: second });
  console.log(`changed the plan: now version ${changed.version}`);

  const replay = yield* Subscriptions.replay(sub.name, { version: changed.version });
  let status = yield* Subscriptions.replayStatus(replay.id);
  while (status.status !== "complete" && status.status !== "failed") {
    yield* Effect.sleep("1 second");
    status = yield* Subscriptions.replayStatus(replay.id);
  }
  console.log("replayed history through the new version, delivering nothing:");
  console.log(JSON.stringify(status.summary, null, 2));
});

Effect.runPromise(program.pipe(Effect.provide(Subscriptions.client({ url, token })))).catch((error) => {
  console.error(error);
  process.exit(1);
});
