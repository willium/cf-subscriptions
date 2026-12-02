import { Schema } from "effect";

/**
 * Clairic's request format: a map of typed fields. An Effect Schema is converted to this once,
 * when the step is defined, so plans can store it as data.
 *
 * Clairic object fields and list items hold scalars only, so a schema with deeper nesting is
 * rejected here, at definition time, instead of failing on the first observation.
 */
export type ScalarType = "text" | "number" | "boolean" | "enum" | "date" | "datetime";

export interface ScalarField {
  readonly type: ScalarType;
  readonly instructions?: string;
  readonly integer?: boolean;
  readonly enum?: ReadonlyArray<string>;
}

export type Field =
  | ScalarField
  | { readonly type: "object"; readonly instructions?: string; readonly properties: Readonly<Record<string, ScalarField>> }
  | {
      readonly type: "list";
      readonly instructions?: string;
      readonly items:
        | "text"
        | "number"
        | "date"
        | { readonly type: "object"; readonly properties: Readonly<Record<string, ScalarField>> };
    };

export interface FieldsSpec {
  readonly fields: Readonly<Record<string, Field>>;
  /** Fields that must come back non-null for the extraction to count as valid. */
  readonly required: ReadonlyArray<string>;
}

type JsonSchema = {
  readonly type?: string;
  readonly description?: string;
  readonly format?: string;
  readonly enum?: ReadonlyArray<unknown>;
  readonly anyOf?: ReadonlyArray<JsonSchema>;
  readonly properties?: Readonly<Record<string, JsonSchema>>;
  readonly required?: ReadonlyArray<string>;
  readonly items?: JsonSchema;
  readonly $ref?: string;
};

export function fieldsFromSchema(schema: Schema.Top): FieldsSpec {
  const document = Schema.toJsonSchemaDocument(schema);
  return fieldsFromJsonSchema(document.schema as JsonSchema, document.definitions as Record<string, JsonSchema>);
}

export function fieldsFromJsonSchema(root: JsonSchema, definitions: Record<string, JsonSchema> = {}): FieldsSpec {
  const resolve = (node: JsonSchema): JsonSchema => {
    if (node.$ref) {
      const name = node.$ref.split("/").pop()!;
      const target = definitions[name];
      if (!target) throw new Error(`Unresolved schema reference ${node.$ref}`);
      return resolve(target);
    }
    // `T | null`, and Effect's encoding of non-finite numbers, both arrive as anyOf.
    if (node.anyOf) {
      const options = node.anyOf.map(resolve).filter((o) => o.type !== "null");
      const number = options.find((o) => o.type === "number" || o.type === "integer");
      const chosen = number ?? options[0];
      if (!chosen || (options.length > 1 && !number)) {
        throw new Error("Union types cannot be extracted; use a literal union (enum) or a single type");
      }
      return { ...chosen, description: node.description ?? chosen.description };
    }
    return node;
  };

  const scalar = (node: JsonSchema, path: string): ScalarField => {
    const n = resolve(node);
    const instructions = n.description;
    if (n.enum) return { type: "enum", enum: n.enum.map(String), instructions };
    switch (n.type) {
      case "string":
        if (n.format === "date") return { type: "date", instructions };
        if (n.format === "date-time") return { type: "datetime", instructions };
        return { type: "text", instructions };
      case "number":
        return { type: "number", instructions };
      case "integer":
        return { type: "number", integer: true, instructions };
      case "boolean":
        return { type: "boolean", instructions };
      default:
        throw new Error(`"${path}" must be a string, number, boolean or enum to be extracted (found ${n.type ?? "unknown"})`);
    }
  };

  const properties = (node: JsonSchema, path: string): Record<string, ScalarField> =>
    Object.fromEntries(Object.entries(node.properties ?? {}).map(([k, v]) => [k, scalar(v, `${path}.${k}`)]));

  const field = (node: JsonSchema, path: string): Field => {
    const n = resolve(node);
    if (n.type === "object") return { type: "object", instructions: n.description, properties: properties(n, path) };
    if (n.type === "array") {
      const item = resolve(n.items ?? {});
      if (item.type === "object") {
        return { type: "list", instructions: n.description, items: { type: "object", properties: properties(item, path) } };
      }
      const inner = scalar(item, `${path}[]`);
      if (inner.type !== "text" && inner.type !== "number" && inner.type !== "date") {
        throw new Error(`"${path}" must be a list of strings, numbers, dates or flat objects`);
      }
      return { type: "list", instructions: n.description, items: inner.type };
    }
    return scalar(n, path);
  };

  const top = resolve(root);
  if (top.type !== "object" || !top.properties) throw new Error("An extraction schema must be a struct");
  return {
    fields: Object.fromEntries(Object.entries(top.properties).map(([k, v]) => [k, field(v, k)])),
    required: top.required ?? [],
  };
}

/** The `fields` map in the shape Clairic's API takes. */
export function toClairicFields(spec: FieldsSpec): Record<string, unknown> {
  const clean = (value: object) => Object.fromEntries(Object.entries(value).filter(([, v]) => v !== undefined));
  return Object.fromEntries(
    Object.entries(spec.fields).map(([name, f]) => {
      if (f.type === "object") {
        return [name, clean({ ...f, properties: Object.fromEntries(Object.entries(f.properties).map(([k, v]) => [k, clean(v)])) })];
      }
      if (f.type === "list" && typeof f.items === "object") {
        const props = Object.fromEntries(Object.entries(f.items.properties).map(([k, v]) => [k, clean(v)]));
        return [name, clean({ ...f, items: { type: "object", properties: props } })];
      }
      return [name, clean(f)];
    }),
  );
}

export interface Extraction {
  /** The extracted record. Fields the input did not determine are absent. */
  readonly value: Record<string, unknown>;
  /** Required fields the input did not determine. Non-empty means the extraction is invalid. */
  readonly missing: ReadonlyArray<string>;
  /** Where each value came from in the input, and how sure the model was. */
  readonly evidence: Readonly<Record<string, { readonly span?: unknown; readonly confidence?: number }>>;
}

/** Reads Clairic's `answers` into a plain record, keeping spans and confidence as evidence. */
export function readAnswers(spec: FieldsSpec, answers: Record<string, unknown>): Extraction {
  const value: Record<string, unknown> = {};
  const evidence: Record<string, { span?: unknown; confidence?: number }> = {};
  const missing: Array<string> = [];
  for (const name of Object.keys(spec.fields)) {
    const answer = answers[name] as { value?: unknown; valid?: boolean; span?: unknown; confidence?: number } | undefined;
    const usable = answer !== undefined && answer.value !== null && answer.value !== undefined && answer.valid !== false;
    if (usable) {
      value[name] = answer.value;
      if (answer.span !== undefined || answer.confidence !== undefined) {
        evidence[name] = { span: answer.span ?? undefined, confidence: answer.confidence };
      }
    } else if (spec.required.includes(name)) {
      missing.push(name);
    }
  }
  return { value, missing, evidence };
}

/** The same fields as a JSON Schema, for models that take one. Every field may be null. */
export function fieldsToJsonSchema(spec: FieldsSpec): Record<string, unknown> {
  const scalar = (f: ScalarField): Record<string, unknown> => {
    const described = f.instructions ? { description: f.instructions } : {};
    switch (f.type) {
      case "number":
        return { type: [f.integer ? "integer" : "number", "null"], ...described };
      case "boolean":
        return { type: ["boolean", "null"], ...described };
      case "enum":
        return { type: ["string", "null"], enum: [...(f.enum ?? []), null], ...described };
      case "date":
        return { type: ["string", "null"], description: `${f.instructions ?? ""} (ISO date, YYYY-MM-DD)`.trim() };
      case "datetime":
        return { type: ["string", "null"], description: `${f.instructions ?? ""} (ISO 8601 date and time)`.trim() };
      default:
        return { type: ["string", "null"], ...described };
    }
  };
  const object = (properties: Readonly<Record<string, ScalarField>>) => ({
    type: "object",
    properties: Object.fromEntries(Object.entries(properties).map(([k, v]) => [k, scalar(v)])),
  });
  const field = (f: Field): Record<string, unknown> => {
    if (f.type === "object") return { ...object(f.properties), ...(f.instructions ? { description: f.instructions } : {}) };
    if (f.type === "list") {
      const items = typeof f.items === "object" ? object(f.items.properties) : { type: f.items === "number" ? "number" : "string" };
      return { type: "array", items, ...(f.instructions ? { description: f.instructions } : {}) };
    }
    return scalar(f);
  };
  return {
    type: "object",
    properties: Object.fromEntries(Object.entries(spec.fields).map(([k, v]) => [k, field(v)])),
    required: Object.keys(spec.fields),
  };
}
