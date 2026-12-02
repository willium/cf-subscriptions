import { Effect, Schema } from "effect";
import type { Decision } from "../core/types";
import { errorMessage } from "../core/util";
import { fieldsFromSchema } from "./fields";
import { StepInvalid, type StepError, type SubscriptionRuntime } from "./runtime";
import * as steps from "./steps";

/**
 * Model steps. Each is a typed wrapper over a Workers AI call (`env.AI.run`), returned as a
 * function you pass to `Stream.mapEffect` or `Stream.filterEffect`. Nothing here is a new model
 * API: Clairic and Clef are Cloudflare's own, and `Llm` is any Workers AI text model.
 *
 * A subscription is meant to narrow as it goes: deterministic filters, then Clef, then an LLM for the
 * few elements that need reasoning, then an agent for the fewer still that need work done.
 */

type Decoded<S extends Schema.Top> = S["Type"];
type StepEffect<A> = Effect.Effect<A, StepError, SubscriptionRuntime>;

/** Validates what a model returned against the schema it was asked for. */
function validated<S extends Schema.Top>(schema: S, label: string) {
  const decode = Schema.decodeUnknownEffect(schema as unknown as Schema.Top & { DecodingServices: never });
  return (raw: unknown): Effect.Effect<Decoded<S>, StepError> =>
    decode(raw).pipe(Effect.mapError((error) => new StepInvalid({ label, message: errorMessage(error) })));
}

/** Clairic: typed values out of unstructured input. Returns null, not a guess, for what the input does not say. */
export const Clairic = {
  extract: <S extends Schema.Top>(schema: S, options: { readonly label?: string } = {}) => {
    const label = options.label ?? "clairic";
    const run = steps.extract({ kind: "clairic" }, fieldsFromSchema(schema), label);
    const check = validated(schema, label);
    return (input: unknown): StepEffect<Decoded<S>> => run(input).pipe(Effect.flatMap(check));
  },
};

interface ClefOptions {
  /** Passing score, from 0 to 1. Default 0.5. A score is not a calibrated probability. */
  readonly threshold?: number;
  readonly criteria?: { readonly true: string; readonly false: string };
  /** Clef-flash answers in tens of milliseconds and suits the hot path; Clef is the more precise. */
  readonly model?: "clef" | "clef-flash";
  readonly label?: string;
}

/** Clef: decisions as scores. No text is generated, so there is no output to pay for or parse. */
export const Clef = {
  /** A yes/no question as a filter. */
  matches: (question: string, options: ClefOptions = {}) =>
    steps.matches({ kind: "clef", model: options.model ?? "clef" }, { question, ...options }, options.label ?? "clef"),

  /** The same question, returning the decision instead of filtering on it. */
  decide: (question: string, options: ClefOptions = {}): ((input: unknown) => StepEffect<Decision>) =>
    steps.decide({ kind: "clef", model: options.model ?? "clef" }, { question, ...options }, options.label ?? "clef"),
};

interface LlmOptions {
  /** A Workers AI text model id. */
  readonly model?: string;
  readonly label?: string;
}

/** A general-purpose LLM on Workers AI, for the elements that need reasoning rather than a score. */
export const Llm = {
  /** Structured output validated against the schema. Slower and costlier than Clairic; more flexible. */
  extract: <S extends Schema.Top>(schema: S, options: LlmOptions & { readonly instructions?: string } = {}) => {
    const label = options.label ?? "llm-extract";
    const run = steps.generate(
      { model: options.model, system: options.instructions, schema: Schema.toJsonSchemaDocument(schema).schema },
      label,
    );
    const check = validated(schema, label);
    return (input: unknown): StepEffect<Decoded<S>> => run(input).pipe(Effect.flatMap(check));
  },

  /** A yes/no question answered by an LLM, with its reasoning kept on the decision. */
  matches: (question: string, options: LlmOptions & { readonly threshold?: number } = {}) =>
    steps.matches({ kind: "llm", model: options.model }, { question, threshold: options.threshold }, options.label ?? "llm"),

  /** Free-form generation: summarize, explain, draft. Emits the text. */
  generate: (instructions: string, options: LlmOptions = {}): ((input: unknown) => StepEffect<string>) => {
    const run = steps.generate({ model: options.model, system: instructions }, options.label ?? "llm");
    return (input) => run(input).pipe(Effect.map(String));
  },
};

/** Extraction models as data, for plans. */
export const Extract = {
  /** "clairic", or any Workers AI text model id for LLM structured output. */
  model: (name: "clairic" | (string & {})): steps.ExtractModel =>
    name === "clairic" ? { kind: "clairic" } : { kind: "llm", model: name },
  /** A function deployed with the Worker. */
  operator: (name: string): steps.ExtractModel => ({ kind: "operator", name }),
  /** An HTTP endpoint implementing the remote operator contract. */
  remote: (url: string): steps.ExtractModel => ({ kind: "remote", url }),
};

export interface DecideSpec {
  readonly model: steps.DecideModel;
  readonly options: steps.DecideOptions;
}

/** Decision models as data, for plans. */
export const Decide = {
  /** "clef", "clef-flash", or any Workers AI text model id. */
  model: (name: "clef" | "clef-flash" | (string & {}), options: steps.DecideOptions): DecideSpec => ({
    model: name === "clef" ? { kind: "clef", model: "clef" } : name === "clef-flash" ? { kind: "clef", model: "clef-flash" } : { kind: "llm", model: name },
    options,
  }),
  operator: (name: string, options: steps.DecideOptions): DecideSpec => ({ model: { kind: "operator", name }, options }),
  remote: (url: string, options: steps.DecideOptions): DecideSpec => ({ model: { kind: "remote", url }, options }),
};
