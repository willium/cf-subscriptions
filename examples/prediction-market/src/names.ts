/**
 * Turns the ways a name gets written into one key, so "Aaron Taylor-Johnson", "aaron taylor johnson"
 * and "Aaron Taylor–Johnson" count as the same actor, and "The Hollywood Reporter" and
 * "hollywoodreporter.com" as the same outlet.
 */
export const nameKey = (name: string): string =>
  name
    .normalize("NFKD")
    .replace(/[̀-ͯ]/g, "")
    .toLowerCase()
    .replace(/^the\s+/, "")
    .replace(/[^a-z0-9]/g, "");

/** "variety.com" → "variety", "www.hollywoodreporter.com" → "hollywoodreporter". */
export const hostKey = (host: string): string => nameKey(host.replace(/^www\./, "").replace(/\.[a-z.]+$/, ""));
