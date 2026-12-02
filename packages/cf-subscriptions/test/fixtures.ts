import { DurableObject } from "cloudflare:workers";
import { Effect, Schema, Stream } from "effect";
import { Clairic, Clef, Destination, type RegisteredOperator, Source, Subscription, type SubscriptionEvent, Where } from "../src/index";

/** Stands in for Workers AI. Tests set `respond` to script the models. */
export const model = {
  calls: [] as Array<{ model: string; input: Record<string, any> }>,
  respond: (_model: string, _input: Record<string, any>): unknown => {
    throw new Error("no model response scripted");
  },
  reset() {
    this.calls.length = 0;
  },
};

export const ai = async (name: string, input: Record<string, unknown>): Promise<unknown> => {
  model.calls.push({ model: name, input });
  return model.respond(name, input);
};

/** Scripts Clairic with a record, and Clef with a score. */
export function scripted(answers: Record<string, unknown>, score: number) {
  return (name: string) => {
    if (name.endsWith("/clairic")) {
      return { answers: Object.fromEntries(Object.entries(answers).map(([k, value]) => [k, { value, confidence: 0.9, span: [0, 4] }])), usage: { input_tokens: 120 } };
    }
    return { answers: { q: { type: "noul", noul: score } }, usage: { input_tokens: 40 } };
  };
}

/** Stands in for Vectorize: exact cosine similarity over whatever was inserted. */
const stored: Array<{ id: string; namespace: string; vector: ReadonlyArray<number> }> = [];
const cosine = (a: ReadonlyArray<number>, b: ReadonlyArray<number>) => {
  const dot = a.reduce((sum, x, i) => sum + x * (b[i] ?? 0), 0);
  const norm = (v: ReadonlyArray<number>) => Math.sqrt(v.reduce((sum, x) => sum + x * x, 0));
  return dot / (norm(a) * norm(b));
};
export const vectors = {
  async query(vector: ReadonlyArray<number>, options: { topK: number; namespace: string }) {
    return stored
      .filter((s) => s.namespace === options.namespace)
      .map((s) => ({ id: s.id, score: cosine(vector, s.vector) }))
      .sort((a, b) => b.score - a.score)
      .slice(0, options.topK);
  },
  async insert(vector: ReadonlyArray<number>, options: { id: string; namespace: string }) {
    stored.push({ ...options, vector });
  },
};

// -- the spec's example subscription, as a fixture ----------------------------------------------

export const Vulnerability = Schema.Struct({
  package: Schema.String.annotate({ description: "The affected package" }),
  affectedVersions: Schema.Array(Schema.String),
  fixedVersion: Schema.optional(Schema.String),
  description: Schema.String,
});

const ourDependencies = new Set(["libfoo", "left-pad"]);
export const handled: Array<SubscriptionEvent<typeof Vulnerability.Type>> = [];

export const security = Subscription.define("software-security", {
  description: "Credible vulnerabilities affecting our dependencies.",
  output: Vulnerability,
  stream: Stream.mergeAll(
    [
      Source.rss({ url: "https://feeds.example.com/advisories.xml", every: "30 seconds" }),
      Source.webhook({ name: "github" }),
      Source.email({ inbox: "security@subscriptions.test", match: { from: ["announce@oss-security.example"] } }),
      // Posts from security researchers, pushed in by a connector that is not part of Subscriptions.
      Source.custom<{ author: string; text: string; isRepost?: boolean }>({
        name: "researchers",
        match: { contains: ["vulnerability", "compromised"], where: Where.field("data.isRepost").ne(true) },
      }),
    ],
    { concurrency: "unbounded" },
  ).pipe(
    Subscription.persist({ retention: "30 days" }),
    Subscription.deduplicate(),
    Stream.mapEffect(Clairic.extract(Vulnerability)),
    Stream.filterEffect(Subscription.step("affects-us", (v: typeof Vulnerability.Type) => Effect.succeed(ourDependencies.has(v.package)))),
    Stream.filterEffect(Clef.matches("Is this credible and worth investigating now?", { threshold: 0.7 })),
  ),
  destinations: [
    Destination.agent({ binding: "AGENT", name: "security-agent", prompt: "Investigate our exposure. Open a draft PR. Do not merge or deploy." }),
  ],
  onEvent: (event) => Effect.sync(() => void handled.push(event)),
});

export const monitor = Subscription.template("page-monitor", {
  description: "Watch pages for mentions of a keyword.",
  input: Schema.Struct({ pages: Schema.Array(Schema.String), keyword: Schema.String }),
  build: (config) =>
    Source.web({ urls: config.pages, every: "1 minute" }).pipe(
      Stream.filterEffect(Subscription.step("mentions-keyword", (page) => Effect.succeed(page.text.toLowerCase().includes(config.keyword)))),
      Stream.map((page) => ({ url: page.url, title: page.data.title })),
    ),
});

export const subscriptions = [security];
export const templates = [monitor];
export const operators: Record<string, RegisteredOperator> = {
  shout: (input) => Effect.succeed({ shouted: String((input as { text?: string }).text ?? input).toUpperCase() }),
};

/** Stands in for a durable agent harness: accepts the event, returns a receipt, does the work later. */
export class TestAgent extends DurableObject {
  async onSubscriptionEvent(event: SubscriptionEvent, options: { prompt?: string; deliveryId: string }): Promise<{ accepted: boolean; operationId: string }> {
    const known = await this.ctx.storage.get(`event:${event.id}`);
    await this.ctx.storage.put(`event:${event.id}`, { event, options });
    return { accepted: known === undefined, operationId: event.id };
  }

  async received(): Promise<Array<{ event: SubscriptionEvent; options: { prompt?: string; deliveryId: string } }>> {
    return [...(await this.ctx.storage.list<{ event: SubscriptionEvent; options: { prompt?: string; deliveryId: string } }>({ prefix: "event:" })).values()];
  }
}
