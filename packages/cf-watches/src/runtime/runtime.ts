import type { DurableState, VectorIndex } from "../sdk/runtime";
import type { WatchesEnv } from "./env";
import type { Registry } from "./registry";

/** What every handler needs: the bindings, the deployed code, and the few calls tests replace. */
export interface Runtime {
  readonly env: WatchesEnv;
  readonly registry: Registry;
  readonly ai: (model: string, input: Record<string, unknown>) => Promise<unknown>;
  readonly vectors: VectorIndex | undefined;
  readonly fetch: typeof fetch;
}

export interface RuntimeOverrides {
  /** Replaces Workers AI. For tests, or to put another provider behind the same model ids. */
  readonly ai?: (env: WatchesEnv) => Runtime["ai"];
  /** Replaces Vectorize. */
  readonly vectors?: (env: WatchesEnv) => VectorIndex | undefined;
}

export function makeRuntime(env: WatchesEnv, registry: Registry, overrides: RuntimeOverrides = {}): Runtime {
  return {
    env,
    registry,
    ai: overrides.ai?.(env) ?? workersAi(env),
    vectors: overrides.vectors ? overrides.vectors(env) : vectorize(env),
    fetch: (input, init) => fetch(input, init),
  };
}

function workersAi(env: WatchesEnv): Runtime["ai"] {
  return async (model, input) => {
    if (!env.AI) throw new Error(`This step needs Workers AI (${model}), and no AI binding is configured`);
    const options = env.WATCHES_AI_GATEWAY ? { gateway: { id: env.WATCHES_AI_GATEWAY } } : undefined;
    return (env.AI.run as (model: string, input: unknown, options?: unknown) => Promise<unknown>)(model, input, options);
  };
}

function vectorize(env: WatchesEnv): VectorIndex | undefined {
  const index = env.VECTORS;
  if (!index) return undefined;
  return {
    async query(vector, { topK, namespace }) {
      const result = await index.query([...vector], { topK, namespace });
      return result.matches.map((m) => ({ id: m.id, score: m.score }));
    },
    async insert(vector, { id, namespace }) {
      await index.upsert([{ id, values: [...vector], namespace }]);
    },
  };
}

/** A watch's durable step state, reached over RPC to its Durable Object. */
export function durableState(env: WatchesEnv, watchId: string): DurableState {
  const object = env.WATCH.getByName(watchId);
  return {
    read: async (key) => (await object.read(key)) ?? undefined,
    write: async (key, next) => object.write(key, next),
  };
}
