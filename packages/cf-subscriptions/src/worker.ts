import { WorkflowEntrypoint, type WorkflowEvent, type WorkflowStep } from "cloudflare:workers";
import type { QueueMessage } from "./core/types";
import { errorMessage } from "./core/util";
import { api, expire, reconcile } from "./runtime/api";
import { dashboard } from "./runtime/dashboard";
import { attemptDelivery } from "./runtime/deliver";
import { log, type SubscriptionsEnv } from "./runtime/env";
import { receiveEmail } from "./runtime/ingest";
import { mcp } from "./runtime/mcp";
import { processObservation } from "./runtime/process";
import { type Registry, syncIfStale } from "./runtime/registry";
import { finishReplay, replayPage, type ReplaySummary } from "./runtime/replay";
import { makeRuntime, type Runtime, type RuntimeOverrides } from "./runtime/runtime";
import { migrate } from "./runtime/schema";
import { Subscriptions as Client } from "./sdk/client";
import type { RegisteredOperator } from "./sdk/runtime";
import type { SubscriptionDefinition, SubscriptionTemplate } from "./sdk/subscription";

export * from "./index";
export { SourceObject } from "./runtime/source-object";
export { SubscriptionObject } from "./runtime/subscription-object";
export type { SubscriptionsEnv } from "./runtime/env";

export interface WorkerOptions extends RuntimeOverrides {
  /** Subscriptions defined in code. */
  readonly subscriptions?: ReadonlyArray<SubscriptionDefinition<any>>;
  /** Templates that can be instantiated through the API. */
  readonly templates?: ReadonlyArray<SubscriptionTemplate<any, any>>;
  /** Custom functions that plans can refer to by name. */
  readonly operators?: Readonly<Record<string, RegisteredOperator>>;
}

/**
 * What the Worker was built with. Set once, when the module loads, by `Subscriptions.worker`; read by
 * the Workflow class, which the runtime constructs itself and so cannot be handed it.
 */
let installed: { readonly registry: Registry; readonly options: WorkerOptions } | undefined;

/**
 * The whole platform as one Worker:
 *
 *   export default Subscriptions.worker({ subscriptions: [security] });
 *   export { SourceObject, SubscriptionObject, ReplayWorkflow } from "cf-subscriptions/worker";
 *
 * `fetch` serves the API, the dashboard and webhook ingestion, `queue` processes observations and retries
 * deliveries, `email` receives mail, and `scheduled` repairs anything an interruption left behind.
 */
function worker(options: WorkerOptions = {}): ExportedHandler<SubscriptionsEnv> {
  const registry: Registry = {
    subscriptions: new Map((options.subscriptions ?? []).map((s) => [s.name, s])),
    templates: new Map((options.templates ?? []).map((t) => [t.name, t])),
    operators: options.operators ?? {},
  };
  installed = { registry, options };
  const runtimeFor = (env: SubscriptionsEnv): Runtime => makeRuntime(env, registry, options);
  const management = api(runtimeFor);
  const mcpServer = mcp(runtimeFor);
  const pages = dashboard(runtimeFor);

  return {
    fetch(request, env, ctx) {
      const { pathname } = new URL(request.url);
      const app = pathname === "/mcp" || pathname.startsWith("/mcp/") ? mcpServer : pathname.startsWith("/v1/") || pathname.startsWith("/in/") ? management : pages;
      return app.fetch(request, env, ctx);
    },

    async queue(batch, env) {
      const runtime = runtimeFor(env);
      const settle = async (message: Message, work: () => Promise<unknown>) => {
        try {
          await work();
          message.ack();
        } catch (error) {
          // One message that fails is retried alone, with a growing delay.
          log("warn", "queue message failed", { body: message.body, attempts: message.attempts, error: errorMessage(error) });
          message.retry({ delaySeconds: Math.min(300, 2 ** message.attempts) });
        }
      };
      const observed: Array<Message> = [];
      const deliveries: Array<Promise<void>> = [];
      for (const message of batch.messages) {
        const body = message.body as QueueMessage;
        if (body.t === "deliver") deliveries.push(settle(message, () => attemptDelivery(runtime, body.deliveryId)));
        else observed.push(message);
      }
      // Observations in a batch are taken in the order they arrived, so steps that keep state see
      // them in sequence. The subscriptions consuming each one still run concurrently. For strict
      // ordering across batches as well, set the consumer's max_concurrency to 1.
      for (const message of observed) {
        const body = message.body as QueueMessage & { t: "observe" };
        await settle(message, () => processObservation(runtime, body.observationId));
      }
      await Promise.all(deliveries);
    },

    async email(message, env) {
      await receiveEmail(env, message);
    },

    async scheduled(_controller, env) {
      await migrate(env.DB);
      const runtime = runtimeFor(env);
      const synced = await syncIfStale(env, registry);
      const repaired = await reconcile(runtime);
      const expired = await expire(env);
      if (synced || expired || repaired.deliveries || repaired.runs || repaired.staleSources) {
        log("info", "scheduled maintenance", { synced, expired, ...repaired });
      }
    },
  };
}

/**
 * Replay as a Workflow: one step per page of observations, so a replay over a month of history
 * survives restarts and resumes where it stopped. Bind it as `REPLAY`.
 */
export class ReplayWorkflow extends WorkflowEntrypoint<SubscriptionsEnv, { replayId: string }> {
  override async run(event: WorkflowEvent<{ replayId: string }>, step: WorkflowStep): Promise<ReplaySummary> {
    if (!installed) throw new Error("Subscriptions.worker() must be the default export of the Worker that defines ReplayWorkflow");
    const runtime = makeRuntime(this.env, installed.registry, installed.options);
    const { replayId } = event.payload;
    for (let page = 0; ; page++) {
      const { done } = await step.do(`page ${page}`, () => replayPage(runtime, replayId));
      if (done) break;
    }
    return step.do("summarize", () => finishReplay(runtime, replayId));
  }
}

/** The management client, plus `worker` to build the Worker itself. */
export const Subscriptions = { ...Client, worker };
