import { Subscriptions } from "cf-subscriptions/worker";
import { accountTopic } from "./subscriptions/account";
import breaking from "./subscriptions/breaking";
import security from "./subscriptions/security";

/**
 * One push source (`x-notifications`) fed by a local Playwright process on your Mac, fanned out to
 * multiple independent subscriptions and any runtime-created plans or template instances.
 */
export default Subscriptions.worker({
  subscriptions: [breaking, security],
  templates: [accountTopic],
});

export { ReplayWorkflow, SourceObject, SubscriptionObject } from "cf-subscriptions/worker";
