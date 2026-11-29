import { Watches } from "cf-watches/worker";
import { withLedger } from "./ledger";
import bond from "./watches/bond";

/** The whole Worker: Watches, with the bot's ledger at /bot/ledger. */
export default withLedger(Watches.worker({ watches: [bond] }));

export { ReplayWorkflow, SourceObject, WatchObject } from "cf-watches/worker";
export { BondTrader } from "./trader";
