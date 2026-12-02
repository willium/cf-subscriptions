import { Subscriptions } from "cf-subscriptions/worker";
import { accountTopic } from "./subscriptions/account";
import breaking from "./subscriptions/breaking";
import security from "./subscriptions/security";

/**
 * One stream, served by a local Playwright process on your Mac and reached through a tunnel, read
 * by multiple independent subscriptions and any runtime-created plans or template instances.
 * Nothing in this Worker receives anything from the Mac: Subscriptions connects out to it.
 */
export default Subscriptions.worker({
  subscriptions: [breaking, security],
  templates: [accountTopic],
});

export { ReplayWorkflow, SourceObject, SubscriptionObject } from "cf-subscriptions/worker";
