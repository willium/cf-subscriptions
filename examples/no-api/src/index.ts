import { Watches } from "cf-watches/worker";
import news from "./watches/news";
import portal from "./watches/portal";
import pricing from "./watches/pricing";
import { webSearch } from "./watches/search";

/**
 * Watches on things that have no API: the open web through Cloudflare's Web Search API, and pages
 * that need a browser (to render, to click through, to sign in) through Browser Run.
 */
export default Watches.worker({
  watches: [news, pricing, portal],
  templates: [webSearch],
});

export { ReplayWorkflow, SourceObject, WatchObject } from "cf-watches/worker";
