import { Effect } from "effect";
import type { Vulnerability } from "./subscriptions/security";

/**
 * A deterministic check, run before any decision model is asked anything. In a real project
 * this list comes from the lockfile at build time; here it is a short list written out, so
 * the example has something to match against.
 */
const dependencies = new Set(["effect", "hono", "express", "next", "react", "vite", "axios", "lodash", "undici", "ws", "wrangler", "jsonwebtoken"]);

export const affectsOurDependencies = (vulnerability: Vulnerability) =>
  Effect.succeed(dependencies.has(vulnerability.package.trim().toLowerCase()));
