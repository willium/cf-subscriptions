import { verifySignature } from "../core/sign";
import { hex, hmacSha256, safeEqual, sha256 } from "../core/util";
import { binding, log, type SubscriptionsEnv } from "./env";
import { recordObservation } from "./observations";
import { EMAIL, parseEmail } from "./parse";
import { migrate } from "./schema";
import type { SourceRow } from "./store";

/** Push ingestion: webhooks, email, and custom sources. */

const MAX_WEBHOOK_BYTES = 1_000_000;
/** Request headers worth keeping as metadata. Never credentials. */
const KEPT_HEADERS = ["x-github-event", "x-github-delivery", "x-gitlab-event", "user-agent", "content-type"];

async function sourcesNamed(env: SubscriptionsEnv, type: string, field: string, value: string): Promise<Array<SourceRow>> {
  await migrate(env.DB);
  const rows = await env.DB.prepare(`SELECT * FROM sources WHERE type = ? AND json_extract(config, '$.${field}') = ? AND status != 'idle'`)
    .bind(type, value)
    .all<SourceRow>();
  return rows.results;
}

/** `POST /in/webhook/<name>`. Acknowledged as soon as the observation is persisted and queued. */
export async function receiveWebhook(env: SubscriptionsEnv, name: string, request: Request): Promise<Response> {
  const sources = await sourcesNamed(env, "webhook", "name", name);
  if (sources.length === 0) return Response.json({ error: `No subscription consumes a webhook named "${name}"` }, { status: 404 });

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

async function verified(env: SubscriptionsEnv, verify: { scheme: string; secret: string }, request: Request, body: string): Promise<boolean> {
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

/** The Email Routing handler. An address is an inbox if some subscription declared `Source.email({ inbox })` for it. */
export async function receiveEmail(env: SubscriptionsEnv, message: ForwardableEmailMessage): Promise<void> {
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
  /** Anything worth keeping beside the content. `from` and `subject` are what `match` checks. */
  readonly metadata?: Record<string, unknown>;
}

/**
 * `POST /v1/push/<name>`. How anything outside Cloudflare feeds a custom source: a connector
 * for some service's API, a browser on your own machine, a script. The subscription does not know
 * the difference between this and a source Subscriptions polls itself.
 */
export async function receivePush(env: SubscriptionsEnv, name: string, input: PushedObservation): Promise<Response> {
  const sources = await sourcesNamed(env, "custom", "name", name);
  if (sources.length === 0) return Response.json({ error: `No subscription consumes a custom source named "${name}"` }, { status: 404 });

  const isJson = input.json !== undefined;
  const body = isJson ? JSON.stringify(input.json) : input.body;
  if (typeof body !== "string" || body === "") return Response.json({ error: "Provide body or json" }, { status: 400 });

  const accepted: Array<string> = [];
  for (const source of sources) {
    const { id } = await recordObservation(env, {
      sourceId: source.id,
      itemKey: input.itemKey ?? (await sha256(body)),
      contentType: input.contentType ?? (isJson ? "application/json" : "text/plain"),
      body,
      url: input.url,
      publishedAt: input.publishedAt,
      metadata: input.metadata,
    });
    accepted.push(id);
  }
  return Response.json({ observationIds: accepted }, { status: 202 });
}
