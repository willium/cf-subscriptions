import { verifySignature } from "../core/sign";
import { hex, hmacSha256, safeEqual, sha256 } from "../core/util";
import { binding, log, type WatchesEnv } from "./env";
import { recordObservation } from "./observations";
import { EMAIL, parseEmail, POST } from "./parse";
import { migrate } from "./schema";
import type { SourceRow } from "./store";

/** Push ingestion: webhooks, email, and anything a connector outside Cloudflare sends in. */

const MAX_WEBHOOK_BYTES = 1_000_000;
/** Request headers worth keeping as metadata. Never credentials. */
const KEPT_HEADERS = ["x-github-event", "x-github-delivery", "x-gitlab-event", "user-agent", "content-type"];

async function sourcesNamed(env: WatchesEnv, type: string, field: string, value: string): Promise<Array<SourceRow>> {
  await migrate(env.DB);
  const rows = await env.DB.prepare(`SELECT * FROM sources WHERE type = ? AND json_extract(config, '$.${field}') = ? AND status != 'idle'`)
    .bind(type, value)
    .all<SourceRow>();
  return rows.results;
}

/** `POST /in/webhook/<name>`. Acknowledged as soon as the observation is persisted and queued. */
export async function receiveWebhook(env: WatchesEnv, name: string, request: Request): Promise<Response> {
  const sources = await sourcesNamed(env, "webhook", "name", name);
  if (sources.length === 0) return Response.json({ error: `No watch consumes a webhook named "${name}"` }, { status: 404 });

  const declared = Number(request.headers.get("content-length") ?? 0);
  if (declared > MAX_WEBHOOK_BYTES) return Response.json({ error: "Payload too large" }, { status: 413 });
  const body = await request.text();
  if (body.length > MAX_WEBHOOK_BYTES) return Response.json({ error: "Payload too large" }, { status: 413 });

  const metadata: Record<string, unknown> = { webhook: name };
  for (const header of KEPT_HEADERS) {
    const value = request.headers.get(header);
    if (value) metadata[header] = value;
  }
  const itemKey =
    request.headers.get("x-github-delivery") ??
    request.headers.get("webhook-id") ??
    request.headers.get("idempotency-key") ??
    (await sha256(body));

  const accepted: Array<string> = [];
  for (const source of sources) {
    const config = JSON.parse(source.config) as { verify?: { scheme: string; secret: string } };
    if (config.verify && !(await verified(env, config.verify, request, body))) continue;
    const { id } = await recordObservation(env, {
      sourceId: source.id,
      itemKey,
      contentType: request.headers.get("content-type") ?? "application/octet-stream",
      body,
      metadata,
    });
    accepted.push(id);
  }
  if (accepted.length === 0) return Response.json({ error: "Signature verification failed" }, { status: 401 });
  return Response.json({ observationIds: accepted }, { status: 202 });
}

async function verified(env: WatchesEnv, verify: { scheme: string; secret: string }, request: Request, body: string): Promise<boolean> {
  const secret = binding<string>(env, verify.secret);
  if (!secret) {
    log("error", "webhook secret is not set", { secret: verify.secret });
    return false;
  }
  switch (verify.scheme) {
    case "github": {
      const given = request.headers.get("x-hub-signature-256") ?? "";
      const expected = `sha256=${hex(await hmacSha256(secret, body))}`;
      return safeEqual(given, expected);
    }
    case "standard-webhooks":
      return verifySignature(secret, request.headers, body);
    case "token": {
      const given = (request.headers.get("authorization") ?? "").replace(/^Bearer\s+/i, "");
      return given !== "" && safeEqual(given, secret);
    }
    default:
      return false;
  }
}

/** The Email Routing handler. An address is an inbox if some watch declared `Source.email({ inbox })` for it. */
export async function receiveEmail(env: WatchesEnv, message: ForwardableEmailMessage): Promise<void> {
  const inbox = message.to.toLowerCase();
  const sources = await sourcesNamed(env, "email", "inbox", inbox);
  if (sources.length === 0) {
    message.setReject("No such inbox");
    return;
  }
  const raw = await new Response(message.raw).text();
  const parsed = await parseEmail(raw);
  for (const source of sources) {
    await recordObservation(env, {
      sourceId: source.id,
      itemKey: parsed.messageId ?? (await sha256(raw)),
      contentType: EMAIL,
      body: raw,
      publishedAt: parsed.date,
      // Matching uses the header From, which is what a person sees; the envelope sender is kept beside it.
      metadata: { from: parsed.from || message.from.toLowerCase(), envelopeFrom: message.from.toLowerCase(), to: inbox, subject: parsed.subject },
    });
  }
}

export interface PushedObservation {
  /** Identifies the item at its source. Defaults to a hash of the body. */
  readonly itemKey?: string;
  readonly contentType?: string;
  /** Raw content. Provide this or `json`. */
  readonly body?: string;
  readonly json?: unknown;
  readonly url?: string;
  readonly publishedAt?: string;
  readonly metadata?: Record<string, unknown>;
}

const PUSH_KEYS: Record<string, string> = { custom: "name", x: "account", gmail: "account" };

/**
 * `POST /v1/push/<type>/<key>`. How a connector outside Cloudflare (an X poller, a Gmail push
 * subscriber, your own adapter) feeds a declared source. The watch does not know the difference.
 */
export async function receivePush(env: WatchesEnv, type: string, key: string, input: PushedObservation): Promise<Response> {
  const field = PUSH_KEYS[type];
  if (!field) return Response.json({ error: `Observations cannot be pushed to "${type}" sources` }, { status: 400 });
  // Accounts are stored lower-cased. A custom source keeps the name it was declared with.
  const sources = await sourcesNamed(env, type, field, type === "custom" ? key : key.toLowerCase());
  if (sources.length === 0) return Response.json({ error: `No watch consumes ${type} source "${key}"` }, { status: 404 });

  const isJson = input.json !== undefined;
  const body = isJson ? JSON.stringify(input.json) : input.body;
  if (typeof body !== "string" || body === "") return Response.json({ error: "Provide body or json" }, { status: 400 });

  const fields = isJson && input.json && typeof input.json === "object" ? (input.json as Record<string, unknown>) : {};
  const derived: Record<string, unknown> =
    type === "x"
      ? { author: String(fields.author ?? "").toLowerCase(), isRepost: Boolean(fields.isRepost) }
      : type === "gmail" && isJson
        ? { from: String(fields.from ?? "").toLowerCase(), subject: fields.subject }
        : {};
  const accepted: Array<string> = [];
  for (const source of sources) {
    const { id } = await recordObservation(env, {
      sourceId: source.id,
      itemKey: input.itemKey ?? (await sha256(body)),
      contentType: input.contentType ?? (type === "x" ? POST : isJson ? "application/json" : type === "gmail" ? EMAIL : "text/plain"),
      body,
      url: input.url,
      publishedAt: input.publishedAt,
      metadata: { ...derived, ...input.metadata },
    });
    accepted.push(id);
  }
  return Response.json({ observationIds: accepted }, { status: 202 });
}
