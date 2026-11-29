import type { RegisteredOperator, WatchDefinition, WatchTemplate } from "../src/index";

/** Filled in by tests. The test Worker is built once, so its registry is mutable here. */
export const watches: Array<WatchDefinition<any>> = [];
export const templates: Array<WatchTemplate<any, any>> = [];
export const operators: Record<string, RegisteredOperator> = {};

/** Stands in for Workers AI. Tests set `respond` to script the models. */
export const model = {
  calls: [] as Array<{ model: string; input: Record<string, unknown> }>,
  respond: (_model: string, _input: Record<string, unknown>): unknown => {
    throw new Error("no model response scripted");
  },
};

export const ai = async (name: string, input: Record<string, unknown>): Promise<unknown> => {
  model.calls.push({ model: name, input });
  return model.respond(name, input);
};
