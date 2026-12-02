import { UserError } from "./util";

/**
 * Subscriptions fetches URLs that come from plans and API calls, so every outbound URL is checked first.
 * Workers cannot reach a private network by address anyway, but a subscription should fail at creation
 * with a clear message, and the check also covers hostnames that only resolve internally.
 */
const BLOCKED_SUFFIXES = [".local", ".internal", ".localhost", ".lan", ".home.arpa"];

export function assertPublicUrl(input: string): URL {
  let url: URL;
  try {
    url = new URL(input);
  } catch {
    throw new UserError(`Not a valid URL: ${input}`);
  }
  if (url.protocol !== "https:" && url.protocol !== "http:") throw new UserError(`Only http and https URLs are allowed: ${input}`);
  if (url.username || url.password) throw new UserError(`URLs must not embed credentials: ${url.origin}`);
  const host = url.hostname.toLowerCase().replace(/^\[|\]$/g, "");
  if (host === "localhost" || BLOCKED_SUFFIXES.some((s) => host.endsWith(s))) throw new UserError(`Host is not public: ${host}`);
  if (isPrivateAddress(host)) throw new UserError(`Address is not public: ${host}`);
  return url;
}

function isPrivateAddress(host: string): boolean {
  const v4 = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(host);
  if (v4) {
    const [a, b] = [Number(v4[1]), Number(v4[2])];
    return (
      a === 0 || a === 10 || a === 127 || a >= 224 ||
      (a === 100 && b >= 64 && b <= 127) ||
      (a === 169 && b === 254) ||
      (a === 172 && b >= 16 && b <= 31) ||
      (a === 192 && b === 168)
    );
  }
  if (host.includes(":")) {
    return host === "::" || host === "::1" || /^f[cd]/.test(host) || /^fe[89ab]/.test(host) || host.startsWith("::ffff:");
  }
  // A bare number is an IPv4 address in decimal form.
  return /^\d+$/.test(host);
}
