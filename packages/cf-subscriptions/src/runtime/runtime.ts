import type { DurableState, VectorIndex } from "../sdk/runtime";
import type { SubscriptionsEnv } from "./env";
import type { Registry } from "./registry";

/** What every handler needs: the bindings, the deployed code, and the few calls tests replace. */
export interface Runtime {
  readonly env: SubscriptionsEnv;
  readonly registry: Registry;
  readonly ai: (model: string, input: Record<string, unknown>) => Promise<unknown>;
  readonly vectors: VectorIndex | undefined;
  readonly fetch: typeof fetch;
}

export interface RuntimeOverrides {
  /** Replaces Workers AI. For tests, or to put another provider behind the same model ids. */
  readonly ai?: (env: SubscriptionsEnv) => Runtime["ai"];
  /** Replaces Vectorize. */
  readonly vectors?: (env: SubscriptionsEnv) => VectorIndex | undefined;
}

export function makeRuntime(env: SubscriptionsEnv, registry: Registry, overrides: RuntimeOverrides = {}): Runtime {
  return {
    env,
    registry,
    ai: overrides.ai?.(env) ?? workersAi(env),
    vectors: overrides.vectors ? overrides.vectors(env) : vectorize(env),
    fetch: (input, init) => fetch(input, init),
  };
}

function workersAi(env: SubscriptionsEnv): Runtime["ai"] {
  return async (model, input) => {
    if (!env.AI) throw new Error(`This step needs Workers AI (${model}), and no AI binding is configured`);
    const options = env.SUBSCRIPTIONS_AI_GATEWAY ? { gateway: { id: env.SUBSCRIPTIONS_AI_GATEWAY } } : undefined;
    return (env.AI.run as (model: string, input: unknown, options?: unknown) => Promise<unknown>)(model, input, options);
  };
}

function vectorize(env: SubscriptionsEnv): VectorIndex | undefined {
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

/** A subscription's durable step state, reached over RPC to its Durable Object. */
export function durableState(env: SubscriptionsEnv, subscriptionId: string): DurableState {
  const object = env.SUBSCRIPTION.getByName(subscriptionId);
  return {
    read: async (key) => (await object.read(key)) ?? undefined,
    write: async (key, next) => object.write(key, next),
  };
}
