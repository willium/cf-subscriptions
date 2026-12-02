import { Subscriptions } from "cf-subscriptions/worker";
import news from "./subscriptions/news";
import portal from "./subscriptions/portal";
import pricing from "./subscriptions/pricing";
import { webSearch } from "./subscriptions/search";

/**
 * Subscriptions on things that have no API: the open web through Cloudflare's Web Search API, and pages
 * that need a browser (to render, to click through, to sign in) through Browser Run.
 */
export default Subscriptions.worker({
  subscriptions: [news, pricing, portal],
  templates: [webSearch],
});

export { ReplayWorkflow, SourceObject, SubscriptionObject } from "cf-subscriptions/worker";
