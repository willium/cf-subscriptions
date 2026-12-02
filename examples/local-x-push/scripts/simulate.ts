/**
 * Simulates x.com push notifications arriving from your Mac without needing a browser, creates a
 * third subscriber at runtime using the `x-account-topic` template, and prints which subscriptions
 * emitted.
 *
 *   SUBSCRIPTIONS_URL=https://subscriptions-x-push.<you>.workers.dev SUBSCRIPTIONS_API_TOKEN=... bun run scripts/simulate.ts
 */
import { Effect } from "effect";
import { Subscriptions } from "cf-subscriptions";
import { type RawXNotification, toPushPayload, X_SOURCE_NAME } from "../src/signal";

const url = process.env.SUBSCRIPTIONS_URL ?? "http://localhost:8787";
const token = process.env.SUBSCRIPTIONS_API_TOKEN ?? "";

const notifications: ReadonlyArray<RawXNotification> = [
  {
    title: "Deadline (@DEADLINE) posted",
    body: "EXCLUSIVE: Studio confirms release date and lead cast for the next franchise film.",
    url: "https://x.com/DEADLINE/status/1001",
    tag: "tweet-1001",
  },
  {
    title: "Security Researcher (@sec_research) posted",
    body: "Heads up: unauthenticated RCE vulnerability (CVE-2026-4242) in libfoo before 2.1.0 is being exploited.",
    url: "https://x.com/sec_research/status/1002",
    tag: "tweet-1002",
  },
  {
    title: "Cloudflare (@Cloudflare) posted",
    body: "Announcing Cloudflare Subscriptions: make the world outside a program a native input to its execution.",
    url: "https://x.com/Cloudflare/status/1003",
    tag: "tweet-1003",
  },
  {
    title: "Random Account (@coffee_fan) posted",
    body: "Great espresso this morning!",
    url: "https://x.com/coffee_fan/status/1004",
    tag: "tweet-1004",
  },
];

const program = Effect.gen(function* () {
  // Add a 3rd subscriber at runtime without touching the local bridge.
  const dynamic = yield* Subscriptions.instantiate(
    "x-account-topic",
    { handles: ["@cloudflare"], question: "Does this announce a new product or platform feature?" },
    { name: "cf-launches" },
  );
  console.log(`created runtime subscriber: ${dynamic.name} (v${dynamic.version})`);

  for (const notif of notifications) {
    const payload = toPushPayload(notif);
    const result = yield* Subscriptions.push(X_SOURCE_NAME, payload);
    console.log(`pushed ${payload.metadata.from ?? "unknown"} → ${result.observationIds.join(", ")}`);
  }

  console.log(`\nInspect each subscription's runs and step funnel at ${url}/`);
});

Effect.runPromise(program.pipe(Effect.provide(Subscriptions.client({ url, token })))).catch((error) => {
  console.error(error);
  process.exit(1);
});
