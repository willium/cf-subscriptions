import { Effect, Schema, Stream } from "effect";
import { assertPublicUrl } from "../core/ssrf";
import type { Predicate, SourceDecl } from "../core/types";
import { durationMs, getPath, UserError } from "../core/util";
import { type FieldsSpec, fieldsFromSchema } from "./fields";
import type { DecideSpec } from "./models";
import { type StepError, SubscriptionRuntime } from "./runtime";
import { declarations } from "./source";
import * as steps from "./steps";

/**
 * A plan is a subscription written as data: the same sources and steps as a code-defined subscription, with
 * every function replaced by the name of a built-in, a registered operator, or an endpoint.
 * Plans are what the API stores and versions, so a subscription can be created or changed without a deploy.
 */
export interface Plan {
  readonly sources: ReadonlyArray<SourceDecl>;
  readonly steps: ReadonlyArray<PlanStep>;
  readonly retentionDays?: number;
}

export type Target = { readonly kind: "operator"; readonly name: string } | { readonly kind: "remote"; readonly url: string };

export type PlanStep =
  | { readonly op: "deduplicate"; readonly by?: string; readonly semantic?: boolean | { readonly threshold?: number }; readonly label?: string }
  | { readonly op: "extract"; readonly fields: FieldsSpec; readonly model: steps.ExtractModel; readonly label?: string }
  | { readonly op: "filter"; readonly where: Predicate; readonly label?: string }
  | { readonly op: "decide"; readonly model: steps.DecideModel; readonly options: steps.DecideOptions; readonly filter: boolean; readonly label?: string }
  | { readonly op: "generate"; readonly instructions: string; readonly model?: string; readonly label?: string }
  | { readonly op: "map"; readonly target: Target; readonly label?: string }
  | { readonly op: "changed"; readonly name: string; readonly key: string; readonly value?: string }
  | { readonly op: "count"; readonly name: string; readonly key: string; readonly withinMs: number; readonly distinct?: string; readonly atLeast?: number };

type PlanFn = (plan: Plan) => Plan;
const add =
  (step: PlanStep): PlanFn =>
  (plan) => ({ ...plan, steps: [...plan.steps, step] });

function isSchema(value: unknown): value is Schema.Top {
  return Schema.isSchema(value);
}

export const Plan = {
  /** Starts a plan from one or more sources. Continue it with `pipe`. */
  from: (...sources: ReadonlyArray<unknown>): Plan => ({ sources: sources.flatMap((s) => declarations(s)), steps: [] }),

  /** How long the observations behind this subscription are kept. */
  retain: (retention: string | number): PlanFn => (plan) => ({
    ...plan,
    retentionDays: Math.max(1, Math.round(durationMs(retention) / 86_400_000)),
  }),

  deduplicate: (options: { readonly by?: string; readonly semantic?: boolean | { readonly threshold?: number } } = {}): PlanFn =>
    add({ op: "deduplicate", ...options }),

  /** Typed data from unstructured content. The schema is stored with the plan. */
  extract: (schema: Schema.Top | FieldsSpec, model: steps.ExtractModel = { kind: "clairic" }): PlanFn =>
    add({ op: "extract", fields: isSchema(schema) ? fieldsFromSchema(schema) : schema, model }),

  /** Keeps elements meeting a deterministic condition, or passing a decision model's threshold. */
  filter: (condition: Predicate | DecideSpec, label?: string): PlanFn =>
    add(
      "model" in condition
        ? { op: "decide", model: condition.model, options: condition.options, filter: true, label }
        : { op: "filter", where: condition, label },
    ),

  /** Records a decision on the event without filtering on it. */
  decide: (decision: DecideSpec, label?: string): PlanFn =>
    add({ op: "decide", model: decision.model, options: decision.options, filter: false, label }),

  /** Has a general-purpose LLM read the element and replace it with its response. */
  generate: (instructions: string, options: { readonly model?: string; readonly label?: string } = {}): PlanFn =>
    add({ op: "generate", instructions, ...options }),

  /** Applies a registered operator or a remote endpoint. */
  map: (target: Target, label?: string): PlanFn => add({ op: "map", target, label }),

  /** Passes an element only when the value at `value` differs from last time, per `key`. Paths are dotted. */
  changed: (options: { readonly name: string; readonly key: string; readonly value?: string }): PlanFn =>
    add({ op: "changed", ...options }),

  /** Passes an element once at least `atLeast` have been seen for its key within the window. */
  count: (options: { readonly name: string; readonly key: string; readonly within: string | number; readonly distinct?: string; readonly atLeast?: number }): PlanFn =>
    add({ op: "count", name: options.name, key: options.key, withinMs: durationMs(options.within), distinct: options.distinct, atLeast: options.atLeast }),
};

/** Custom logic a plan can refer to. */
export const Operator = {
  /** A function passed to `Subscriptions.worker({ operators })`, by name. */
  named: (name: string): Target => ({ kind: "operator", name }),
  /** An HTTP endpoint implementing the remote operator contract. */
  remote: (url: string): Target => ({ kind: "remote", url }),
};

type Comparison = { eq(v: unknown): Predicate; ne(v: unknown): Predicate; gt(v: number): Predicate; gte(v: number): Predicate; lt(v: number): Predicate; lte(v: number): Predicate; in(v: ReadonlyArray<unknown>): Predicate; contains(v: unknown): Predicate; matches(pattern: string): Predicate; exists(): Predicate };

/** Deterministic conditions as data: `Where.field("severity").in(["high", "critical"])`. */
export const Where = {
  field: (path: string): Comparison => ({
    eq: (value) => ({ path, op: "eq", value }),
    ne: (value) => ({ path, op: "ne", value }),
    gt: (value) => ({ path, op: "gt", value }),
    gte: (value) => ({ path, op: "gte", value }),
    lt: (value) => ({ path, op: "lt", value }),
    lte: (value) => ({ path, op: "lte", value }),
    in: (value) => ({ path, op: "in", value }),
    contains: (value) => ({ path, op: "contains", value }),
    matches: (value) => ({ path, op: "matches", value }),
    exists: () => ({ path, op: "exists" }),
  }),
  all: (...predicates: ReadonlyArray<Predicate>): Predicate => ({ all: predicates }),
  any: (...predicates: ReadonlyArray<Predicate>): Predicate => ({ any: predicates }),
  not: (predicate: Predicate): Predicate => ({ not: predicate }),
};

// ---------------------------------------------------------------------------------------------
// Validation: a plan arrives over the API as untrusted JSON.
// ---------------------------------------------------------------------------------------------

const OPS = new Set(["deduplicate", "extract", "filter", "decide", "generate", "map", "changed", "count"]);
const SOURCE_TYPES = new Set(["web", "rss", "api", "search", "browser", "websocket", "email", "webhook", "custom"]);

export function validatePlan(input: unknown): Plan {
  const fail = (message: string): never => {
    throw new UserError(`Invalid plan: ${message}`);
  };
  if (!input || typeof input !== "object") fail("expected an object");
  const plan = input as Plan;
  if (!Array.isArray(plan.sources) || plan.sources.length === 0) fail("at least one source is required");
  if (!Array.isArray(plan.steps)) fail("steps must be an array");
  if (plan.sources.length > 200) fail("a plan can declare at most 200 sources");
  if (plan.steps.length > 50) fail("a plan can have at most 50 steps");

  for (const [i, decl] of plan.sources.entries()) {
    const type = decl?.spec?.type;
    if (!SOURCE_TYPES.has(type)) fail(`sources[${i}] has unknown type "${String(type)}"`);
    if (!decl.spec.config || typeof decl.spec.config !== "object") fail(`sources[${i}] has no config`);
    const url = decl.spec.config.url;
    if (type === "web" || type === "rss" || type === "api") {
      if (typeof url !== "string") fail(`sources[${i}] needs a url`);
      assertPublicUrl(url as string);
    }
    if (type === "websocket") {
      if (typeof url !== "string" || !/^wss?:\/\//.test(url)) fail(`sources[${i}] needs a wss:// url`);
      assertPublicUrl((url as string).replace(/^ws/, "http"));
    }
    if (type === "search" && (typeof decl.spec.config.query !== "string" || !decl.spec.config.query.trim())) fail(`sources[${i}] needs a query`);
    if (type === "browser") {
      const { extract, script } = decl.spec.config as { extract?: unknown; script?: unknown };
      if (typeof url === "string") assertPublicUrl(url);
      if (!extract === (typeof script !== "string")) fail(`sources[${i}] needs either extract or script`);
      if (extract && typeof url !== "string") fail(`sources[${i}] needs a url to extract from`);
    }
    if (decl.everyMs !== undefined && !(Number.isFinite(decl.everyMs) && decl.everyMs >= 5_000)) {
      fail(`sources[${i}] cannot be checked more often than every 5 seconds`);
    }
  }

  for (const [i, step] of plan.steps.entries()) {
    if (!step || !OPS.has(step.op)) fail(`steps[${i}] has unknown op "${String(step?.op)}"`);
    if (step.op === "extract") {
      if (!step.fields?.fields || Object.keys(step.fields.fields).length === 0) fail(`steps[${i}] extracts no fields`);
      if (step.model?.kind === "remote") assertPublicUrl(step.model.url);
    }
    if (step.op === "decide") {
      if (typeof step.options?.question !== "string" || !step.options.question.trim()) fail(`steps[${i}] needs a question`);
      if (step.model?.kind === "remote") assertPublicUrl(step.model.url);
    }
    if (step.op === "map" && step.target?.kind === "remote") assertPublicUrl(step.target.url);
    if (step.op === "generate" && typeof step.instructions !== "string") fail(`steps[${i}] needs instructions`);
    if ((step.op === "changed" || step.op === "count") && (!step.name || typeof step.key !== "string")) {
      fail(`steps[${i}] needs a name and a key`);
    }
  }
  return plan;
}

// ---------------------------------------------------------------------------------------------
// Interpretation: a plan becomes the same Effect stream a code-defined subscription would be.
// ---------------------------------------------------------------------------------------------

type Flow = Stream.Stream<unknown, StepError, SubscriptionRuntime>;

export function compilePlan(plan: Plan): Flow {
  let flow: Flow = Stream.unwrap(
    Effect.gen(function* () {
      const runtime = yield* SubscriptionRuntime;
      if (plan.retentionDays) runtime.declare({ retentionDays: plan.retentionDays });
      return Stream.fromIterable(runtime.feed(plan.sources) as ReadonlyArray<unknown>);
    }),
  );
  for (const step of plan.steps) flow = apply(flow, step);
  return flow;
}

function apply(flow: Flow, step: PlanStep): Flow {
  switch (step.op) {
    case "deduplicate": {
      const by = step.by;
      return flow.pipe(
        Stream.filterEffect(
          steps.deduplicate({ by: by ? (input) => String(getPath(input, by)) : undefined, semantic: step.semantic }, step.label),
        ),
      );
    }
    case "extract":
      return flow.pipe(Stream.mapEffect(steps.extract(step.model, step.fields, step.label ?? labelFor(step.model))));
    case "filter":
      return flow.pipe(Stream.filterEffect(steps.where(step.where, step.label)));
    case "decide": {
      const label = step.label ?? labelFor(step.model);
      if (step.filter) return flow.pipe(Stream.filterEffect(steps.matches(step.model, step.options, label)));
      // A decision that does not filter leaves the element as it was and rides along on the event.
      const run = steps.decide(step.model, step.options, label);
      return flow.pipe(Stream.mapEffect((input) => run(input).pipe(Effect.as(input))));
    }
    case "generate":
      return flow.pipe(Stream.mapEffect(steps.generate({ model: step.model, system: step.instructions }, step.label)));
    case "map":
      return flow.pipe(Stream.mapEffect(steps.transform(step.target, step.label ?? step.target.kind)));
    case "changed": {
      const { key, value } = step;
      return flow.pipe(
        Stream.filterEffect(
          steps.changed({
            name: step.name,
            key: (input) => String(getPath(input, key)),
            value: value ? (input) => getPath(input, value) : undefined,
          }),
        ),
      );
    }
    case "count": {
      const { key, distinct, atLeast = 1 } = step;
      const run = steps.count({
        name: step.name,
        key: (input) => String(getPath(input, key)),
        withinMs: step.withinMs,
        distinct: distinct ? (input) => String(getPath(input, distinct)) : undefined,
      });
      return flow.pipe(Stream.filterEffect((input) => run(input).pipe(Effect.map((n) => n >= atLeast))));
    }
  }
}

function labelFor(model: steps.ExtractModel | steps.DecideModel): string {
  switch (model.kind) {
    case "clairic":
      return "clairic";
    case "clef":
      return model.model;
    case "llm":
      return "llm";
    case "operator":
      return model.name;
    case "remote":
      return "remote";
  }
}

/** A plan's steps as the dashboard shows them, before any run exists. */
export function describeSteps(plan: Plan): Array<{ kind: string; label: string }> {
  return plan.steps.map((step) => {
    switch (step.op) {
      case "extract":
        return { kind: "extract", label: step.label ?? labelFor(step.model) };
      case "decide":
        return { kind: "decide", label: step.label ?? labelFor(step.model) };
      case "filter":
        return { kind: "filter", label: step.label ?? "filter" };
      case "generate":
        return { kind: "generate", label: step.label ?? "llm" };
      case "map":
        return { kind: "map", label: step.label ?? step.target.kind };
      case "deduplicate":
        return { kind: "deduplicate", label: step.label ?? "deduplicate" };
      case "changed":
      case "count":
        return { kind: "state", label: step.name };
    }
  });
}
