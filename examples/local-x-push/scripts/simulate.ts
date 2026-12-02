/**
 * Stands in for the Mac bridge without a browser: serves the same stream, and emits a few
 * notifications once Subscriptions has connected to it.
 *
 *   X_BRIDGE_AUTHORIZATION="Bearer …" bun run scripts/simulate.ts
 *   then expose port 8788 through a tunnel (see the README)
 *
 * Nothing is emitted until something connects, and nothing connects until a subscription that
 * reads the stream is active: deploy the Worker and run `POST /v1/sync` first.
 */
import { serveSignals, streamPath } from "../bridge/serve";
import { type RawXNotification, toSignal } from "../src/signal";

const port = Number(process.env.X_BRIDGE_PORT ?? 8788);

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

const stream = serveSignals({ port, authorization: process.env.X_BRIDGE_AUTHORIZATION });
console.log(`Serving at ws://localhost:${port}${streamPath}. Waiting for Subscriptions to connect…`);

while (stream.subscribers === 0) await new Promise((resolve) => setTimeout(resolve, 250));

for (const notification of notifications) {
  const signal = toSignal({ ...notification, receivedAt: new Date().toISOString() });
  stream.emit(signal);
  console.log(`emitted ${signal.handle ?? "unknown"}: ${signal.text.slice(0, 80)}`);
  await new Promise((resolve) => setTimeout(resolve, 1000));
}
console.log("Done. Leave this running to stay subscribed to, or press Ctrl+C.");
