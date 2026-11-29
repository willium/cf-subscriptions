import { Context, Data, Effect, Layer, Stream } from "effect";
import type { DestinationSpec, WatchEvent } from "../core/types";
import type { PushedObservation } from "../runtime/ingest";
import type { ReplayRequest, ReplaySummary } from "../runtime/replay";
import type { Plan } from "./plan";

/**
 * The management API as Effects. Use it from anywhere: another Worker, a server, a script.
 *
 *   const program = Effect.gen(function* () {
 *     const watch = yield* Watches.create({ name: "candidate-announcements", plan });
 *     yield* Watches.addDestination(watch.id, Destination.webhook(newsroomEndpoint));
 *   });
 *   Effect.runPromise(program.pipe(Effect.provide(Watches.client({ url, token }))));
 */
export interface ClientConfig {
  /** Where the Watches Worker is deployed. */
  readonly url: string;
  readonly token: string;
  /** Defaults to global fetch. Pass a service binding's fetch to call from another Worker without leaving Cloudflare. */
  readonly fetch?: typeof fetch;
}

export class WatchesClient extends Context.Service<WatchesClient, ClientConfig>()("cf-watches/WatchesClient") {}

export class WatchesError extends Data.TaggedError("WatchesError")<{ readonly status: number; readonly message: string }> {}

type Call<A> = Effect.Effect<A, WatchesError, WatchesClient>;

function call<A>(method: string, path: string, body?: unknown): Call<A> {
  return Effect.gen(function* () {
    const config = yield* WatchesClient;
    return yield* Effect.tryPromise({
      try: async () => {
        const response = await (config.fetch ?? fetch)(new URL(path, config.url), {
          method,
          headers: { authorization: `Bearer ${config.token}`, ...(body === undefined ? {} : { "content-type": "application/json" }) },
          body: body === undefined ? undefined : JSON.stringify(body),
        });
        const json = (await response.json().catch(() => ({}))) as { error?: string };
        if (!response.ok) throw new WatchesError({ status: response.status, message: json.error ?? response.statusText });
        return json as A;
      },
      catch: (error) => (error instanceof WatchesError ? error : new WatchesError({ status: 0, message: String(error) })),
    });
  });
}

export interface WatchRef {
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
async function* subscribe(config: ClientConfig, watch: string, cursor: number): AsyncGenerator<WatchEvent & { seq: number }> {
  let last = cursor;
  for (;;) {
    const url = new URL(`/v1/watches/${encodeURIComponent(watch)}/events?cursor=${last}`, config.url);
    const response = await (config.fetch ?? fetch)(url, { headers: { authorization: `Bearer ${config.token}`, accept: "text/event-stream" } });
    if (!response.ok || !response.body) throw new WatchesError({ status: response.status, message: `Could not subscribe to ${watch}` });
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
        yield { ...(JSON.parse(data) as WatchEvent), seq };
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
}

export const Watches = {
  /** Where the API is and how to authenticate. Provide it to any program that uses `Watches`. */
  client: (config: ClientConfig): Layer.Layer<WatchesClient> => Layer.succeed(WatchesClient, config),

  /** Creates a plan-defined watch, or a new version of it if one with this name exists. */
  create: (input: { readonly name: string; readonly plan: Plan }): Call<WatchRef> => call("POST", "/v1/watches", input),

  /** Replaces a watch's plan. Observations already being processed finish on the version they started with. */
  update: (watch: string, input: { readonly plan: Plan }): Call<WatchRef & { changed: boolean }> =>
    call("PUT", `/v1/watches/${encodeURIComponent(watch)}`, input),

  /** Creates an instance of a template deployed with the Worker. */
  instantiate: (template: string, input: unknown, options: { readonly name?: string } = {}): Call<WatchRef> =>
    call("POST", `/v1/templates/${encodeURIComponent(template)}/instances`, { input, name: options.name }),

  list: (): Call<{ watches: ReadonlyArray<Record<string, unknown>> }> => call("GET", "/v1/watches"),
  get: (watch: string): Call<Record<string, unknown>> => call("GET", `/v1/watches/${encodeURIComponent(watch)}`),
  pause: (watch: string): Call<{ id: string }> => call("POST", `/v1/watches/${encodeURIComponent(watch)}/pause`),
  resume: (watch: string): Call<{ id: string }> => call("POST", `/v1/watches/${encodeURIComponent(watch)}/resume`),
  remove: (watch: string): Call<{ deleted: string }> => call("DELETE", `/v1/watches/${encodeURIComponent(watch)}`),

  /** Adds a destination. For webhooks, the response carries the secret the receiver verifies signatures with. */
  addDestination: (watch: string, destination: DestinationSpec): Call<{ id: string; type: string; secret?: string }> =>
    call("POST", `/v1/watches/${encodeURIComponent(watch)}/destinations`, destination),

  removeDestination: (id: string): Call<{ deleted: string }> => call("DELETE", `/v1/destinations/${encodeURIComponent(id)}`),

  /**
   * A watch's events as a stream: everything after `cursor`, then each new event as it is emitted.
   * The watch runs whether or not anything is subscribed.
   */
  events: <A = unknown>(watch: string, options: { readonly cursor?: number } = {}): Stream.Stream<WatchEvent<A> & { seq: number }, WatchesError, WatchesClient> =>
    Stream.unwrap(
      Effect.gen(function* () {
        const config = yield* WatchesClient;
        return Stream.fromAsyncIterable(
          subscribe(config, watch, options.cursor ?? 0) as AsyncGenerator<WatchEvent<A> & { seq: number }>,
          (error) => (error instanceof WatchesError ? error : new WatchesError({ status: 0, message: String(error) })),
        );
      }),
    ),

  /** Runs retained observations through a version of a watch. Records what it would emit; delivers nothing. */
  replay: (watch: string, request: ReplayRequest = {}): Call<{ id: string; status: string }> =>
    call("POST", `/v1/watches/${encodeURIComponent(watch)}/replay`, request),

  replayStatus: (id: string): Call<ReplayStatus> => call("GET", `/v1/replays/${encodeURIComponent(id)}`),

  /** Labels an observation as relevant or not for a watch. Replays report precision and recall against labels. */
  label: (watch: string, observationId: string, relevant: boolean): Call<unknown> =>
    call("PUT", `/v1/watches/${encodeURIComponent(watch)}/labels/${encodeURIComponent(observationId)}`, { relevant }),

  /** Feeds a `Source.custom`, `Source.x` or `Source.gmail` from outside. */
  push: (type: "custom" | "x" | "gmail", key: string, observation: PushedObservation): Call<{ observationIds: ReadonlyArray<string> }> =>
    call("POST", `/v1/push/${type}/${encodeURIComponent(key)}`, observation),

  /** The secret a remote operator endpoint verifies Watches' requests with. One per origin. */
  operatorSecret: (url: string): Call<{ origin: string; secret: string }> => call("GET", `/v1/operators/secret?url=${encodeURIComponent(url)}`),

  /** Registers the watches defined in code. Run after each deploy. */
  sync: (): Call<{ watches: ReadonlyArray<{ name: string; version: number; created: boolean }> }> => call("POST", "/v1/sync"),
};
