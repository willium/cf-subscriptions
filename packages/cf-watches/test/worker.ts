import { Watches } from "../src/worker";
import { ai, operators, templates, watches } from "./fixtures";

export default Watches.worker({ watches, templates, operators, ai: () => ai, vectors: () => undefined });
export { ReplayWorkflow, SourceObject, WatchObject } from "../src/worker";
export { TestAgent } from "./fixtures";
