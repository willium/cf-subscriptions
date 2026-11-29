import type { MatchConfig, Observation, QueueMessage } from "../core/types";
import { evaluate, nowIso, sha256, stableId } from "../core/util";
import type { WatchesEnv } from "./env";
import { EMAIL, FEED_ENTRY, htmlToText, parseEmail, POST, stripTags } from "./parse";
import { envelope, type ObservationRow } from "./store";

/** Larger bodies are cut. A watch reads text, and a megabyte of it is already more than a model takes. */
export const MAX_BODY_CHARS = 1_000_000;

export interface NewObservation {
  readonly sourceId: string;
  /** What identifies this item within its source: a feed entry id, a message id, a URL. */
  readonly itemKey: string;
  readonly contentType: string;
  readonly body: string;
  readonly url?: string;
  readonly publishedAt?: string;
  readonly previousId?: string;
  readonly metadata?: Record<string, unknown>;
}

/**
 * Persists an observation and hands it to processing: content to R2, envelope to D1, id to the
 * queue, in that order. Every step lands on the same keys if repeated, so a caller that is
 * interrupted can simply call again.
 */
export async function recordObservation(env: WatchesEnv, input: NewObservation): Promise<{ id: string; created: boolean }> {
  const body = input.body.length > MAX_BODY_CHARS ? input.body.slice(0, MAX_BODY_CHARS) : input.body;
  const contentHash = await sha256(body);
  const id = await stableId("obs", input.sourceId, input.itemKey, contentHash);
  const key = `observations/${input.sourceId}/${id}`;
  const now = nowIso();

  await env.BLOBS.put(key, body, { httpMetadata: { contentType: input.contentType } });
  const [inserted] = await env.DB.batch([
    env.DB.prepare(
      `INSERT INTO observations
         (id, source_id, item_key, observed_at, published_at, content_type, content_hash, r2_key, url, previous_id, size, metadata)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING`,
    ).bind(
      id,
      input.sourceId,
      input.itemKey,
      now,
      input.publishedAt ?? null,
      input.contentType,
      contentHash,
      key,
      input.url ?? null,
      input.previousId ?? null,
      body.length,
      JSON.stringify(input.metadata ?? {}),
    ),
    env.DB.prepare("UPDATE sources SET last_observed_at = ? WHERE id = ?").bind(now, input.sourceId),
  ]);
  await env.PROCESS_QUEUE.send({ t: "observe", observationId: id } satisfies QueueMessage);
  return { id, created: (inserted?.meta.changes ?? 0) > 0 };
}

/** Loads an observation's content and parses it according to its type. */
export async function hydrate(env: WatchesEnv, row: ObservationRow): Promise<Observation> {
  const object = await env.BLOBS.get(row.r2_key);
  if (!object) throw new Error(`Content for observation ${row.id} is no longer retained`);
  const raw = await object.text();
  const base = envelope(row);
  const type = row.content_type.split(";")[0]!.trim().toLowerCase();

  if (type === FEED_ENTRY) {
    const entry = JSON.parse(raw) as { title?: string; summary?: string; content?: string; author?: string };
    const body = stripTags(entry.content ?? entry.summary);
    return { ...base, data: entry, text: [entry.title, entry.author ? `By ${entry.author}` : "", body].filter(Boolean).join("\n") };
  }
  if (type === POST) {
    const post = JSON.parse(raw) as { author?: string; text?: string };
    return { ...base, data: post, text: `@${post.author ?? "unknown"}: ${post.text ?? ""}` };
  }
  if (type === EMAIL) {
    const email = await parseEmail(raw);
    return { ...base, data: email, text: `From: ${email.from}\nSubject: ${email.subject}\n\n${email.text}` };
  }
  if (type === "text/html" || type === "application/xhtml+xml") {
    const page = await htmlToText(raw);
    return { ...base, data: { html: raw, title: page.title }, text: [page.title, page.text].filter(Boolean).join("\n\n") };
  }
  if (type === "application/json" || type.endsWith("+json")) {
    try {
      const data = JSON.parse(raw) as unknown;
      return { ...base, data, text: typeof data === "string" ? data : JSON.stringify(data, null, 1) };
    } catch {
      return { ...base, data: raw, text: raw };
    }
  }
  return { ...base, data: raw, text: raw };
}

export interface MatchResult {
  readonly matched: boolean;
  readonly reason?: string;
  /** The observation as this watch should see it: narrowed to a selector when one applies. */
  readonly observation: Observation;
  /** Hash of the selected part of a page, when a selector applies. */
  readonly selectionHash?: string;
}

/** Applies the cheap, deterministic conditions a watch placed on a source. */
export async function applyMatch(observation: Observation, match: MatchConfig | undefined): Promise<MatchResult> {
  if (!match) return { matched: true, observation };
  const metadata = observation.metadata as { from?: string; author?: string; subject?: string; isRepost?: boolean };
  const lower = (s: unknown) => String(s ?? "").toLowerCase();

  if (match.from) {
    const sender = lower(metadata.from ?? metadata.author);
    if (!match.from.some((allowed) => lower(allowed) === sender)) return { matched: false, reason: "sender not matched", observation };
  }
  if (match.subject?.contains && !lower(metadata.subject).includes(lower(match.subject.contains))) {
    return { matched: false, reason: "subject not matched", observation };
  }
  if (match.excludeReposts && metadata.isRepost) return { matched: false, reason: "repost", observation };

  let seen = observation;
  let selectionHash: string | undefined;
  if (match.selector) {
    const html = (observation.data as { html?: string } | undefined)?.html;
    if (typeof html === "string") {
      const selected = await htmlToText(html, match.selector);
      if (!selected.text) return { matched: false, reason: "selector matched nothing", observation };
      seen = { ...observation, text: selected.text };
      selectionHash = await sha256(selected.text);
    }
  }

  if (match.contains) {
    const needles = typeof match.contains === "string" ? [match.contains] : match.contains;
    const haystack = seen.text.toLowerCase();
    if (!needles.some((n) => haystack.includes(n.toLowerCase()))) return { matched: false, reason: "text not matched", observation: seen };
  }
  if (match.where && !evaluate(match.where, seen)) return { matched: false, reason: "condition not met", observation: seen };
  return { matched: true, observation: seen, selectionHash };
}
