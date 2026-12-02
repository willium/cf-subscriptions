import { Effect, Stream } from "effect";
import { type BrowserScriptContext, Destination, Source, Subscription, Where } from "cf-subscriptions";
import { WEBHOOK } from "../competitor";

interface Order {
  readonly order: string;
  readonly status: string;
  readonly eta: string | null;
}

/**
 * A supplier's portal: order status behind a login, no API, no feed, no email when it changes.
 * The script signs in with two Worker secrets, opens the orders table and returns its rows.
 * The secrets are read when the script runs and are never part of the subscription's definition.
 */
async function readOrders({ page, secrets }: BrowserScriptContext) {
  await page.goto("https://portal.supplier.example.com/login");
  await page.type("input[name=email]", secrets.PARTNER_PORTAL_EMAIL);
  await page.type("input[name=password]", secrets.PARTNER_PORTAL_PASSWORD);
  await Promise.all([page.waitForNavigation(), page.click("button[type=submit]")]);

  await page.goto("https://portal.supplier.example.com/orders?status=open");
  await page.waitForSelector("table.orders tbody tr");
  // This callback runs inside the page. It is kept to anonymous expressions: a named helper
  // would be wrapped by Wrangler's bundler in a `__name` call the page has never heard of.
  return page.$$eval("table.orders tbody tr", (rows: Array<any>) =>
    rows.map((row) => [...row.querySelectorAll("td")].map((td: any) => td.textContent.trim())).map((cells: Array<string>) => ({
      order: cells[0],
      status: cells[2],
      eta: cells[3] || null,
    })),
  );
}

export default Subscription.define("supplier-orders", {
  stream: Source.browser<Order>({
    script: readOrders,
    secrets: ["PARTNER_PORTAL_EMAIL", "PARTNER_PORTAL_PASSWORD"],
    items: "",
    key: "order",
    compare: ["status", "eta"],
    every: "30 minutes",
    // Every open order is seen on the first run; say so once, then report changes.
    backfill: 50,
  }).pipe(
    // Changes worth interrupting someone for. "Processing" to "Processing" never reaches here.
    Subscription.where(Where.field("data.status").matches("shipped|delayed|cancelled|backordered")),
    Stream.mapEffect((observation) => Effect.succeed(observation.data)),
  ),

  destinations: [Destination.webhook(WEBHOOK)],
});
