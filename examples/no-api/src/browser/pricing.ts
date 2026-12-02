import type { BrowserScriptContext } from "cf-subscriptions";

/**
 * Reads a pricing page the way a person would, so the result is comparable from one run to the
 * next. The page shows annual prices by default and guesses the region from where the browser
 * is, which for Browser Run could be anywhere; both are pinned before anything is read.
 *
 * This function runs in Cloudflare's browser, not in the Worker. Only its source is sent, so it
 * uses nothing from outside itself. The selectors are for a typical pricing page; adjust them to
 * the real one.
 */
export async function readPricing({ page, url }: BrowserScriptContext) {
  await page.goto(url, { waitUntil: "networkidle0" });

  await page.select("select[name=region]", "eu");
  await page.click("[data-billing=monthly]");
  await page.waitForSelector("[data-plan] [data-price]");

  return page.$$eval("[data-plan]", (cards: Array<any>) =>
    cards.map((card) => ({
      plan: card.getAttribute("data-plan"),
      price: card.querySelector("[data-price]")?.textContent?.trim() ?? null,
      limits: [...card.querySelectorAll("li")].map((li: any) => li.textContent.trim()),
    })),
  );
}
