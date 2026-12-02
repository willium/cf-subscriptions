import { base64, hmacSha256, safeEqual } from "./util";

/**
 * Outbound requests are signed the Standard Webhooks way: three headers, and an HMAC-SHA256 over
 * `id.timestamp.body`. The id is stable across retries, so it doubles as an idempotency key, and
 * the timestamp lets a receiver reject replays.
 *
 * Each destination gets its own key, derived from one root secret, so no key is stored anywhere.
 */
export async function deriveKey(rootSecret: string, subject: string): Promise<Uint8Array> {
  return hmacSha256(rootSecret, `cf-subscriptions:${subject}`);
}

/** The key in the form a receiver configures: `whsec_` followed by base64. */
export function formatSecret(key: Uint8Array): string {
  return `whsec_${base64(key)}`;
}

export function parseSecret(secret: string): Uint8Array {
  const raw = atob(secret.startsWith("whsec_") ? secret.slice(6) : secret);
  return Uint8Array.from(raw, (c) => c.charCodeAt(0));
}

/** Checks that a client-supplied Standard Webhooks secret is `whsec_<base64>` with 16–256 bytes. */
export function isValidWebhookSecret(secret: unknown): secret is string {
  if (typeof secret !== "string" || !secret.startsWith("whsec_")) return false;
  try {
    const bytes = parseSecret(secret);
    return bytes.length >= 16 && bytes.length <= 256;
  } catch {
    return false;
  }
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();

function fromBase64(value: string): Uint8Array {
  const raw = atob(value);
  return Uint8Array.from(raw, (c) => c.charCodeAt(0));
}

async function wrapKey(rootSecret: string, context: string, usage: "encrypt" | "decrypt"): Promise<CryptoKey> {
  const raw = await deriveKey(rootSecret, `secret-wrap:${context}`);
  return crypto.subtle.importKey("raw", raw, { name: "AES-GCM" }, false, [usage]);
}

/** Encrypts a client-supplied secret at rest using AES-GCM keyed from the Worker's root secret. */
export async function encryptSecret(rootSecret: string, context: string, plaintext: string): Promise<string> {
  const key = await wrapKey(rootSecret, context, "encrypt");
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const ciphertext = new Uint8Array(
    await crypto.subtle.encrypt({ name: "AES-GCM", iv, additionalData: encoder.encode(context) }, key, encoder.encode(plaintext)),
  );
  return `v1:${base64(iv)}.${base64(ciphertext)}`;
}

/** Decrypts a secret wrapped by `encryptSecret`. */
export async function decryptSecret(rootSecret: string, context: string, wrapped: string): Promise<string> {
  if (!wrapped.startsWith("v1:")) throw new Error("Unsupported wrapped secret format");
  const parts = wrapped.slice(3).split(".");
  if (parts.length !== 2) throw new Error("Malformed wrapped secret");
  const key = await wrapKey(rootSecret, context, "decrypt");
  const iv = fromBase64(parts[0]!);
  const ciphertext = fromBase64(parts[1]!);
  const plain = await crypto.subtle.decrypt({ name: "AES-GCM", iv, additionalData: encoder.encode(context) }, key, ciphertext);
  return decoder.decode(plain);
}

export async function signedHeaders(key: Uint8Array, id: string, body: string, now = Date.now()): Promise<Record<string, string>> {
  const timestamp = Math.floor(now / 1000).toString();
  const signature = base64(await hmacSha256(key, `${id}.${timestamp}.${body}`));
  return { "webhook-id": id, "webhook-timestamp": timestamp, "webhook-signature": `v1,${signature}` };
}

/** For receivers. Returns false for a bad signature or a timestamp outside the tolerance. */
export async function verifySignature(
  secret: string | Uint8Array,
  headers: Headers | Record<string, string>,
  body: string,
  options: { toleranceSeconds?: number; now?: number } = {},
): Promise<boolean> {
  const read = (name: string) => (headers instanceof Headers ? headers.get(name) : headers[name]) ?? "";
  const id = read("webhook-id");
  const timestamp = read("webhook-timestamp");
  const given = read("webhook-signature");
  if (!id || !timestamp || !given) return false;
  const age = Math.abs((options.now ?? Date.now()) / 1000 - Number(timestamp));
  if (!Number.isFinite(age) || age > (options.toleranceSeconds ?? 300)) return false;
  const key = typeof secret === "string" ? parseSecret(secret) : secret;
  const expected = base64(await hmacSha256(key, `${id}.${timestamp}.${body}`));
  for (const candidate of given.split(" ")) {
    const [version, signature] = candidate.split(",");
    if (version === "v1" && signature && (await safeEqual(signature, expected))) return true;
  }
  return false;
}
