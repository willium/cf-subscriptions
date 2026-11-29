import { Watches } from "../src/worker";
import { ai, operators, templates, vectors, watches } from "./fixtures";

export default Watches.worker({ watches, templates, operators, ai: () => ai, vectors: () => vectors });
export { ReplayWorkflow, SourceObject, WatchObject } from "../src/worker";
export { TestAgent } from "./fixtures";
