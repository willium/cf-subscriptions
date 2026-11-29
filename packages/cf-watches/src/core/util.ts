import type { Predicate } from "./types";

const encoder = new TextEncoder();

export async function sha256(input: string | ArrayBuffer | Uint8Array): Promise<string> {
  const bytes = typeof input === "string" ? encoder.encode(input) : input;
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  return hex(new Uint8Array(digest));
}

export function hex(bytes: Uint8Array): string {
  let out = "";
  for (const b of bytes) out += b.toString(16).padStart(2, "0");
  return out;
}

/**
 * A stable identifier derived from its inputs. Every record that can be written twice under
 * at-least-once delivery gets one of these, so the second write lands on the first.
 */
export async function stableId(prefix: string, ...parts: ReadonlyArray<string | number | undefined>): Promise<string> {
  const digest = await sha256(parts.map((p) => String(p ?? "")).join("\u001f"));
  return `${prefix}_${digest.slice(0, 24)}`;
}

/** JSON with sorted keys, so equal values hash equally. */
export function canonical(value: unknown): string {
  return JSON.stringify(sortKeys(value));
}

function sortKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortKeys);
  if (value && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value as object).sort()) {
      const v = (value as Record<string, unknown>)[key];
      if (v !== undefined) out[key] = sortKeys(v);
    }
    return out;
  }
  return value;
}

export function nowIso(): string {
  return new Date().toISOString();
}

const UNITS: Record<string, number> = {
  ms: 1, milli: 1, millis: 1, millisecond: 1, milliseconds: 1,
  s: 1000, sec: 1000, secs: 1000, second: 1000, seconds: 1000,
  m: 60_000, min: 60_000, mins: 60_000, minute: 60_000, minutes: 60_000,
  h: 3_600_000, hr: 3_600_000, hour: 3_600_000, hours: 3_600_000,
  d: 86_400_000, day: 86_400_000, days: 86_400_000,
  w: 604_800_000, week: 604_800_000, weeks: 604_800_000,
};

/** Parses "30 seconds", "5m", "1 hour" or a number of milliseconds. */
export function durationMs(input: string | number): number {
  if (typeof input === "number") return input;
  const match = /^\s*(\d+(?:\.\d+)?)\s*([a-z]+)\s*$/i.exec(input);
  const unit = match ? UNITS[match[2]!.toLowerCase()] : undefined;
  if (!match || unit === undefined) throw new Error(`Unrecognized duration: "${input}"`);
  return Math.round(Number(match[1]) * unit);
}

export function getPath(value: unknown, path: string): unknown {
  if (path === "" || path === ".") return value;
  let current: unknown = value;
  for (const key of path.split(".")) {
    if (current === null || current === undefined) return undefined;
    current = (current as Record<string, unknown>)[key];
  }
  return current;
}

export function evaluate(predicate: Predicate, value: unknown): boolean {
  if ("all" in predicate) return predicate.all.every((p) => evaluate(p, value));
  if ("any" in predicate) return predicate.any.some((p) => evaluate(p, value));
  if ("not" in predicate) return !evaluate(predicate.not, value);
  const actual = getPath(value, predicate.path);
  const expected = predicate.value;
  switch (predicate.op) {
    case "exists":
      return (actual !== undefined && actual !== null) === (expected === undefined ? true : Boolean(expected));
    case "eq":
      return canonical(actual) === canonical(expected);
    case "ne":
      return canonical(actual) !== canonical(expected);
    case "gt":
      return typeof actual === "number" && actual > Number(expected);
    case "gte":
      return typeof actual === "number" && actual >= Number(expected);
    case "lt":
      return typeof actual === "number" && actual < Number(expected);
    case "lte":
      return typeof actual === "number" && actual <= Number(expected);
    case "in":
      return Array.isArray(expected) && expected.some((e) => canonical(e) === canonical(actual));
    case "contains": {
      if (Array.isArray(actual)) return actual.some((a) => canonical(a) === canonical(expected));
      return typeof actual === "string" && actual.toLowerCase().includes(String(expected).toLowerCase());
    }
    case "matches":
      return typeof actual === "string" && new RegExp(String(expected), "i").test(actual);
  }
}

/** Keeps trace output small enough to store inline. */
export function summarize(value: unknown, limit = 4000): unknown {
  if (value === undefined) return undefined;
  const json = JSON.stringify(value);
  if (json === undefined) return String(value);
  return json.length <= limit ? value : { truncated: true, bytes: json.length, preview: json.slice(0, limit) };
}

/** The caller asked for something that cannot be done as asked. Reported back to them, not logged as a fault. */
export class UserError extends Error {
  constructor(
    message: string,
    readonly status: 400 | 404 | 409 = 400,
  ) {
    super(message);
  }
}

export function errorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  if (typeof error === "string") return error;
  try {
    return JSON.stringify(error);
  } catch {
    return String(error);
  }
}

export function base64(bytes: Uint8Array): string {
  let binary = "";
  for (const b of bytes) binary += String.fromCharCode(b);
  return btoa(binary);
}

export async function hmacSha256(key: string | Uint8Array, message: string): Promise<Uint8Array> {
  const raw = typeof key === "string" ? encoder.encode(key) : key;
  const cryptoKey = await crypto.subtle.importKey("raw", raw, { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  return new Uint8Array(await crypto.subtle.sign("HMAC", cryptoKey, encoder.encode(message)));
}

/** Constant-time string comparison, by comparing digests of both sides. */
export async function safeEqual(a: string, b: string): Promise<boolean> {
  const [da, db] = await Promise.all([
    crypto.subtle.digest("SHA-256", encoder.encode(a)),
    crypto.subtle.digest("SHA-256", encoder.encode(b)),
  ]);
  const ua = new Uint8Array(da);
  const ub = new Uint8Array(db);
  let diff = 0;
  for (let i = 0; i < ua.length; i++) diff |= ua[i]! ^ ub[i]!;
  return diff === 0;
}

/** Full jitter: a random delay between half the backoff and the whole of it. */
export function backoffMs(attempt: number, baseMs: number, capMs: number): number {
  const ceiling = Math.min(capMs, baseMs * 2 ** Math.max(0, attempt - 1));
  return Math.round(ceiling / 2 + (Math.random() * ceiling) / 2);
}
