import { Context, Data, Effect, Layer, Stream } from "effect";
import type { DestinationSpec, SubscriptionEvent } from "../core/types";
import type { PushedObservation } from "../runtime/ingest";
import type { ReplayRequest, ReplaySummary } from "../runtime/replay";
import type { Plan } from "./plan";

/**
 * The management API as Effects. Use it from anywhere: another Worker, a server, a script.
 *
 *   const program = Effect.gen(function* () {
 *     const sub = yield* Subscriptions.create({ name: "candidate-announcements", plan });
 *     yield* Subscriptions.addDestination(sub.id, Destination.webhook(newsroomEndpoint));
 *   });
 *   Effect.runPromise(program.pipe(Effect.provide(Subscriptions.client({ url, token }))));
 */
export interface ClientConfig {
  /** Where the Subscriptions Worker is deployed. */
  readonly url: string;
  readonly token: string;
  /** Defaults to global fetch. Pass a service binding's fetch to call from another Worker without leaving Cloudflare. */
  readonly fetch?: typeof fetch;
}

export class SubscriptionsClient extends Context.Service<SubscriptionsClient, ClientConfig>()("cf-subscriptions/SubscriptionsClient") {}

export class SubscriptionsError extends Data.TaggedError("SubscriptionsError")<{ readonly status: number; readonly message: string }> {}

type Call<A> = Effect.Effect<A, SubscriptionsError, SubscriptionsClient>;

function call<A>(method: string, path: string, body?: unknown): Call<A> {
  return Effect.gen(function* () {
    const config = yield* SubscriptionsClient;
    return yield* Effect.tryPromise({
      try: async () => {
        const response = await (config.fetch ?? fetch)(new URL(path, config.url), {
          method,
          headers: { authorization: `Bearer ${config.token}`, ...(body === undefined ? {} : { "content-type": "application/json" }) },
          body: body === undefined ? undefined : JSON.stringify(body),
        });
        const json = (await response.json().catch(() => ({}))) as { error?: string };
        if (!response.ok) throw new SubscriptionsError({ status: response.status, message: json.error ?? response.statusText });
        return json as A;
      },
      catch: (error) => (error instanceof SubscriptionsError ? error : new SubscriptionsError({ status: 0, message: String(error) })),
    });
  });
}

export interface SubscriptionRef {
  readonly id: string;
  readonly name: string;
  readonly version: number;
}

export interface ReplayStatus {
  readonly id: string;
  readonly status: "queued" | "running" | "complete" | "failed";
  readonly processed: number;
  readonly summary: ReplaySummary | null;
}

/** Reads a server-sent event stream, reconnecting from the last event seen. */
async function* subscribe(config: ClientConfig, subscription: string, cursor: number): AsyncGenerator<SubscriptionEvent & { seq: number }> {
  let last = cursor;
  for (;;) {
    const url = new URL(`/v1/subscriptions/${encodeURIComponent(subscription)}/events?cursor=${last}`, config.url);
    const response = await (config.fetch ?? fetch)(url, { headers: { authorization: `Bearer ${config.token}`, accept: "text/event-stream" } });
    if (!response.ok || !response.body) throw new SubscriptionsError({ status: response.status, message: `Could not subscribe to ${subscription}` });
    const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
    let buffer = "";
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += value;
      let end: number;
      while ((end = buffer.indexOf("\n\n")) !== -1) {
        const frame = buffer.slice(0, end);
        buffer = buffer.slice(end + 2);
        const id = /^id: (\d+)$/m.exec(frame)?.[1];
        const data = /^data: (.*)$/m.exec(frame)?.[1];
        if (!id || !data) continue;
        const seq = Number(id);
        // The same event can arrive twice around a reconnect; the sequence number settles it.
        if (seq <= last) continue;
        last = seq;
        yield { ...(JSON.parse(data) as SubscriptionEvent), seq };
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
}

export const Subscriptions = {
  /** Where the API is and how to authenticate. Provide it to any program that uses `Subscriptions`. */
  client: (config: ClientConfig): Layer.Layer<SubscriptionsClient> => Layer.succeed(SubscriptionsClient, config),

  /** Creates a plan-defined subscription, or a new version of it if one with this name exists. */
  create: (input: { readonly name: string; readonly plan: Plan }): Call<SubscriptionRef> => call("POST", "/v1/subscriptions", input),

  /** Replaces a subscription's plan. Observations already being processed finish on the version they started with. */
  update: (subscription: string, input: { readonly plan: Plan }): Call<SubscriptionRef & { changed: boolean }> =>
    call("PUT", `/v1/subscriptions/${encodeURIComponent(subscription)}`, input),

  /** Creates an instance of a template deployed with the Worker. */
  instantiate: (template: string, input: unknown, options: { readonly name?: string } = {}): Call<SubscriptionRef> =>
    call("POST", `/v1/templates/${encodeURIComponent(template)}/instances`, { input, name: options.name }),

  list: (): Call<{ subscriptions: ReadonlyArray<Record<string, unknown>> }> => call("GET", "/v1/subscriptions"),
  get: (subscription: string): Call<Record<string, unknown>> => call("GET", `/v1/subscriptions/${encodeURIComponent(subscription)}`),
  pause: (subscription: string): Call<{ id: string }> => call("POST", `/v1/subscriptions/${encodeURIComponent(subscription)}/pause`),
  resume: (subscription: string): Call<{ id: string }> => call("POST", `/v1/subscriptions/${encodeURIComponent(subscription)}/resume`),
  remove: (subscription: string): Call<{ deleted: string }> => call("DELETE", `/v1/subscriptions/${encodeURIComponent(subscription)}`),

  /** Adds a destination. For webhooks, the response carries the secret the receiver verifies signatures with. */
  addDestination: (subscription: string, destination: DestinationSpec): Call<{ id: string; type: string; secret?: string }> =>
    call("POST", `/v1/subscriptions/${encodeURIComponent(subscription)}/destinations`, destination),

  removeDestination: (id: string): Call<{ deleted: string }> => call("DELETE", `/v1/destinations/${encodeURIComponent(id)}`),

  /**
   * A subscription's events as a stream: everything after `cursor`, then each new event as it is emitted.
   * The subscription runs whether or not anything is subscribed.
   */
  events: <A = unknown>(subscription: string, options: { readonly cursor?: number } = {}): Stream.Stream<SubscriptionEvent<A> & { seq: number }, SubscriptionsError, SubscriptionsClient> =>
    Stream.unwrap(
      Effect.gen(function* () {
        const config = yield* SubscriptionsClient;
        return Stream.fromAsyncIterable(
          subscribe(config, subscription, options.cursor ?? 0) as AsyncGenerator<SubscriptionEvent<A> & { seq: number }>,
          (error) => (error instanceof SubscriptionsError ? error : new SubscriptionsError({ status: 0, message: String(error) })),
        );
      }),
    ),

  /** Runs retained observations through a version of a subscription. Records what it would emit; delivers nothing. */
  replay: (subscription: string, request: ReplayRequest = {}): Call<{ id: string; status: string }> =>
    call("POST", `/v1/subscriptions/${encodeURIComponent(subscription)}/replay`, request),

  replayStatus: (id: string): Call<ReplayStatus> => call("GET", `/v1/replays/${encodeURIComponent(id)}`),

  /** Labels an observation as relevant or not for a subscription. Replays report precision and recall against labels. */
  label: (subscription: string, observationId: string, relevant: boolean): Call<unknown> =>
    call("PUT", `/v1/subscriptions/${encodeURIComponent(subscription)}/labels/${encodeURIComponent(observationId)}`, { relevant }),

  /** Writes one record to a stream, which `Source.custom` reads by name. To keep writing, hold a `Publisher` instead. */
  push: (name: string, observation: PushedObservation): Call<{ observationIds: ReadonlyArray<string> }> =>
    call("POST", `/v1/streams/${encodeURIComponent(name)}`, observation),

  /** The secret a remote operator endpoint verifies Subscriptions' requests with. One per origin. */
  operatorSecret: (url: string): Call<{ origin: string; secret: string }> => call("GET", `/v1/operators/secret?url=${encodeURIComponent(url)}`),

  /** Registers the subscriptions defined in code. Run after each deploy. */
  sync: (): Call<{ subscriptions: ReadonlyArray<{ name: string; version: number; created: boolean }> }> => call("POST", "/v1/sync"),
};
