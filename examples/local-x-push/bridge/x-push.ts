/**
 * Local Mac bridge: keeps x.com open in a persistent Playwright browser profile, intercepts every
 * push notification as soon as it arrives (both `window.Notification` and Service Worker
 * `registration.showNotification`), and dispatches it to Cloudflare Subscriptions.
 *
 * The bridge does not know what is subscribed downstream. Any subscription on the Worker that
 * consumes `Source.custom({ name: "x-notifications" })` receives the observation immediately.
 *
 * Prerequisites (on your Mac, outside the Worker bundle):
 *   pnpm add -D playwright   # or run in a separate local directory with playwright installed
 *   npx playwright install chromium
 *
 * Run:
 *   SUBSCRIPTIONS_URL=https://subscriptions-x-push.<you>.workers.dev \
 *   SUBSCRIPTIONS_API_TOKEN=... \
 *   bun run bridge/x-push.ts
 *
 * Optional environment variables:
 *   X_PROFILE_DIR=./.x-profile   persistent Chromium profile so you stay signed in
 *   X_HEADLESS=0                 set to 1 after signing in once and enabling notifications on x.com
 */
import { chromium } from "playwright";
import { type RawXNotification, toPushPayload, X_SOURCE_NAME } from "../src/signal";

const workerUrl = process.env.SUBSCRIPTIONS_URL ?? "http://localhost:8787";
const token = process.env.SUBSCRIPTIONS_API_TOKEN ?? "";
const profileDir = process.env.X_PROFILE_DIR ?? "./.x-profile";
const headless = process.env.X_HEADLESS === "1";

if (!token) {
  console.error("Set SUBSCRIPTIONS_API_TOKEN before starting the bridge.");
  process.exit(1);
}

async function dispatch(notification: RawXNotification): Promise<void> {
  const payload = toPushPayload({ ...notification, receivedAt: notification.receivedAt ?? new Date().toISOString() });
  const response = await fetch(`${workerUrl.replace(/\/$/, "")}/v1/push/${X_SOURCE_NAME}`, {
    method: "POST",
    headers: {
      authorization: `Bearer ${token}`,
      "content-type": "application/json",
    },
    body: JSON.stringify(payload),
  });
  const text = await response.text();
  if (!response.ok) {
    console.error(`[push failed ${response.status}] ${payload.metadata.from ?? "unknown"}: ${text}`);
    return;
  }
  console.log(`[pushed] ${payload.metadata.from ?? "unknown"} — ${payload.json.text.slice(0, 100)} (${text})`);
}

async function hookServiceWorker(worker: { evaluate: (fn: () => void) => Promise<unknown> }): Promise<void> {
  try {
    await worker.evaluate(() => {
      const scope = globalThis as unknown as {
        __cfSubHooked?: boolean;
        registration?: { showNotification: (title: string, options?: NotificationOptions) => Promise<void> };
        clients?: { matchAll: (opts: { type: string; includeUncontrolled?: boolean }) => Promise<Array<{ postMessage: (msg: unknown) => void }>> };
      };
      if (scope.__cfSubHooked || !scope.registration) return;
      scope.__cfSubHooked = true;

      const original = scope.registration.showNotification.bind(scope.registration);
      scope.registration.showNotification = async (title: string, options: NotificationOptions = {}) => {
        const data = (options.data ?? {}) as { url?: string; uri?: string };
        const message = {
          type: "cf-subscriptions:x-push",
          notification: {
            title,
            body: options.body ?? "",
            tag: options.tag || undefined,
            url: data.url ?? data.uri,
            receivedAt: new Date().toISOString(),
          },
        };
        const windows = (await scope.clients?.matchAll({ type: "window", includeUncontrolled: true })) ?? [];
        for (const win of windows) win.postMessage(message);
        return original(title, options);
      };
    });
  } catch (error) {
    console.warn("Could not instrument service worker:", error);
  }
}

async function main(): Promise<void> {
  const context = await chromium.launchPersistentContext(profileDir, {
    headless,
    permissions: ["notifications"],
  });

  // Expose a host callback the page invokes as soon as any notification fires.
  await context.exposeBinding("__cfSubscriptionsPush", async (_source, notification: RawXNotification) => {
    await dispatch(notification).catch((error) => console.error("dispatch error:", error));
  });

  // Intercept both direct `new Notification(...)` calls and messages relayed from the Service Worker.
  await context.addInitScript(() => {
    const push = (notification: RawXNotification) => {
      void (window as unknown as { __cfSubscriptionsPush?: (n: RawXNotification) => Promise<void> }).__cfSubscriptionsPush?.(notification);
    };

    const NativeNotification = window.Notification;
    if (typeof NativeNotification === "function") {
      const Wrapped = function (this: unknown, title: string, options: NotificationOptions = {}) {
        const data = (options.data ?? {}) as { url?: string; uri?: string };
        push({
          title,
          body: options.body ?? "",
          tag: options.tag || undefined,
          url: data.url ?? data.uri,
          receivedAt: new Date().toISOString(),
        });
        return new NativeNotification(title, options);
      } as unknown as typeof Notification;
      Object.assign(Wrapped, NativeNotification);
      Wrapped.prototype = NativeNotification.prototype;
      window.Notification = Wrapped;
    }

    navigator.serviceWorker?.addEventListener("message", (event) => {
      const payload = event.data as { type?: string; notification?: RawXNotification } | undefined;
      if (payload?.type === "cf-subscriptions:x-push" && payload.notification) push(payload.notification);
    });
  });

  for (const sw of context.serviceWorkers()) await hookServiceWorker(sw);
  context.on("serviceworker", (sw) => void hookServiceWorker(sw));

  const page = context.pages()[0] ?? (await context.newPage());
  await page.goto("https://x.com/home", { waitUntil: "domcontentloaded" });

  console.log(`Watching x.com push notifications → ${workerUrl}/v1/push/${X_SOURCE_NAME}`);
  console.log("If this is your first run, sign into x.com and enable desktop notifications for accounts you follow.");
  console.log("Press Ctrl+C to stop.");

  process.on("SIGINT", async () => {
    await context.close();
    process.exit(0);
  });
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
