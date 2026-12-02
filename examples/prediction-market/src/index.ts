import { Subscriptions } from "cf-subscriptions/worker";
import { withLedger } from "./ledger";
import bond from "./subscriptions/bond";

/** The whole Worker: Subscriptions, with the bot's ledger at /bot/ledger. */
export default withLedger(Subscriptions.worker({ subscriptions: [bond] }));

export { ReplayWorkflow, SourceObject, SubscriptionObject } from "cf-subscriptions/worker";
export { BondTrader } from "./trader";
