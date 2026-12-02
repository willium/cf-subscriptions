import { XMLParser } from "fast-xml-parser";
import PostalMime from "postal-mime";

/**
 * Deterministic parsing. Nothing here uses a model: a valid feed, a JSON body, a MIME message
 * and an HTML page all have parsers.
 */

export const FEED_ENTRY = "application/vnd.cf-subscriptions.feed-entry+json";
/** One result from the Web Search API, with the query that found it. */
export const SEARCH_RESULT = "application/vnd.cf-subscriptions.search-result+json";
export const EMAIL = "message/rfc822";

export interface ParsedEntry {
  readonly key: string;
  readonly entry: {
    title?: string;
    link?: string;
    id?: string;
    published?: string;
    author?: string;
    summary?: string;
    content?: string;
  };
}

const xml = new XMLParser({ ignoreAttributes: false, attributeNamePrefix: "@", textNodeName: "#text", trimValues: true });

function text(node: unknown): string | undefined {
  if (node === undefined || node === null) return undefined;
  if (typeof node === "string") return node;
  if (typeof node === "number") return String(node);
  if (Array.isArray(node)) return text(node[0]);
  if (typeof node === "object") return text((node as Record<string, unknown>)["#text"]);
  return undefined;
}

function list<T>(node: T | ReadonlyArray<T> | undefined): ReadonlyArray<T> {
  if (node === undefined || node === null) return [];
  return Array.isArray(node) ? node : [node as T];
}

function isoDate(value: string | undefined): string | undefined {
  if (!value) return undefined;
  const time = Date.parse(value);
  return Number.isNaN(time) ? undefined : new Date(time).toISOString();
}

/** RSS 2.0, RSS 1.0 (RDF) and Atom. Entries come back in document order, which is newest first by convention. */
export function parseFeed(source: string): Array<ParsedEntry> {
  const doc = xml.parse(source) as Record<string, any>;
  const out: Array<ParsedEntry> = [];

  const atom = doc.feed;
  if (atom) {
    for (const e of list<Record<string, any>>(atom.entry)) {
      const links = list<Record<string, any>>(e.link);
      const link = (links.find((l) => !l["@rel"] || l["@rel"] === "alternate") ?? links[0])?.["@href"] as string | undefined;
      const entry = {
        title: text(e.title),
        link,
        id: text(e.id),
        published: isoDate(text(e.updated) ?? text(e.published)),
        author: text(e.author?.name),
        summary: text(e.summary),
        content: text(e.content),
      };
      out.push({ key: entry.id ?? entry.link ?? entry.title ?? "", entry });
    }
    return out.filter((e) => e.key);
  }

  const items = doc.rss?.channel?.item ?? doc["rdf:RDF"]?.item;
  for (const i of list<Record<string, any>>(items)) {
    const entry = {
      title: text(i.title),
      link: text(i.link),
      id: text(i.guid),
      published: isoDate(text(i.pubDate) ?? text(i["dc:date"])),
      author: text(i.author) ?? text(i["dc:creator"]),
      summary: text(i.description),
      content: text(i["content:encoded"]),
    };
    out.push({ key: entry.id ?? entry.link ?? entry.title ?? "", entry });
  }
  return out.filter((e) => e.key);
}

const SKIPPED = "script, style, noscript, template, svg, head";
const BLOCKS = "p, div, br, li, tr, h1, h2, h3, h4, h5, h6, article, section, header, footer, blockquote, pre, table, ul, ol";

/**
 * The readable text of a page, or of the parts of it matching a selector. Streaming, via
 * HTMLRewriter, so a large page is never held as a DOM.
 */
export async function htmlToText(html: string, selector?: string): Promise<{ text: string; title?: string }> {
  const parts: Array<string> = [];
  let title = "";
  let skipped = 0;
  let selected = selector ? 0 : 1;

  const track = (onEnter: () => void, onLeave: () => void) => ({
    element(element: Element) {
      onEnter();
      try {
        element.onEndTag(onLeave);
      } catch {
        // Void elements have no end tag.
        onLeave();
      }
    },
  });

  let rewriter = new HTMLRewriter()
    .on("title", { text: (chunk) => void (title += chunk.text) })
    .on(SKIPPED, track(() => skipped++, () => skipped--))
    .on(BLOCKS, { element: () => void parts.push("\n") })
    .onDocument({
      text(chunk) {
        if (selected > 0 && skipped === 0) parts.push(chunk.text);
      },
    });
  if (selector) rewriter = rewriter.on(selector, track(() => selected++, () => selected--));

  await rewriter.transform(new Response(html)).arrayBuffer();
  const body = decodeEntities(parts.join(""))
    .replace(/[ \t\r\f\v]+/g, " ")
    .replace(/ ?\n ?/g, "\n")
    .replace(/\n{3,}/g, "\n\n")
    .trim();
  return { text: body, title: decodeEntities(title).trim() || undefined };
}

const ENTITIES: Record<string, string> = { amp: "&", lt: "<", gt: ">", quot: '"', apos: "'", nbsp: " " };

function decodeEntities(input: string): string {
  return input.replace(/&(#x?[0-9a-f]+|[a-z]+);/gi, (whole, code: string) => {
    if (code[0] === "#") {
      const point = code[1]?.toLowerCase() === "x" ? parseInt(code.slice(2), 16) : parseInt(code.slice(1), 10);
      return Number.isFinite(point) && point > 0 && point <= 0x10ffff ? String.fromCodePoint(point) : whole;
    }
    return ENTITIES[code.toLowerCase()] ?? whole;
  });
}

/** Markup in feed summaries and email bodies, reduced to text without a rewriter pass. */
export function stripTags(input: string | undefined): string {
  if (!input) return "";
  return decodeEntities(input.replace(/<(script|style)[\s\S]*?<\/\1>/gi, " ").replace(/<[^>]+>/g, " "))
    .replace(/\s+/g, " ")
    .trim();
}

export interface ParsedEmail {
  readonly from: string;
  readonly to: ReadonlyArray<string>;
  readonly subject: string;
  readonly text: string;
  readonly html?: string;
  readonly messageId?: string;
  readonly date?: string;
}

export async function parseEmail(raw: string | ArrayBuffer | ReadableStream): Promise<ParsedEmail> {
  const message = await PostalMime.parse(raw as never);
  const body = message.text?.trim() || stripTags(message.html);
  return {
    from: (message.from?.address ?? "").toLowerCase(),
    to: (message.to ?? []).map((a) => (a.address ?? "").toLowerCase()).filter(Boolean),
    subject: message.subject ?? "",
    text: body,
    html: message.html || undefined,
    messageId: message.messageId || undefined,
    date: isoDate(message.date),
  };
}
