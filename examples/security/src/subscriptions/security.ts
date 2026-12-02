import { Schema, Stream } from "effect";
import { Clairic, Clef, Destination, Source, Subscription, Where } from "cf-subscriptions";
import { affectsOurDependencies } from "../dependencies";

/** What Clairic is asked to pull out of each advisory, post, page change or email. */
export const Vulnerability = Schema.Struct({
  package: Schema.String.annotate({ description: "Name of the affected software package, as published in its registry" }),
  affectedVersions: Schema.Array(Schema.String).annotate({ description: "Version ranges that are affected" }),
  fixedVersion: Schema.optional(Schema.String.annotate({ description: "First version containing the fix" })),
  severity: Schema.optional(Schema.Literals(["low", "moderate", "high", "critical"])),
  description: Schema.String.annotate({ description: "One or two sentences on what the vulnerability allows" }),
});
export type Vulnerability = typeof Vulnerability.Type;

/**
 * The spec's example: subscribe to security researchers, advisory databases, vendor pages, a mailing
 * list and GitHub, and when something affects our software, wake an agent to prepare a fix.
 *
 * Deploy once. Nothing here runs until something is observed.
 */
export default Subscription.define("software-security", {
  stream: Stream.mergeAll(
    [
      // GitHub's advisory database, as a JSON API. Each advisory is one observation.
      Source.api({
        url: "https://api.github.com/advisories?ecosystem=npm&per_page=30&sort=published",
        items: "",
        key: "ghsa_id",
        every: "10 minutes",
        backfill: 5,
      }),

      // Security mailing lists and vendor blogs that publish feeds.
      Source.rss({
        urls: ["https://seclists.org/rss/oss-sec.rss", "https://nodejs.org/en/feed/vulnerability.xml"],
        every: "5 minutes",
      }),

      // A vendor page with no feed: only the list of advisories matters, not the rest of the page.
      Source.web({
        url: "https://openssl-library.org/news/vulnerabilities/index.html",
        every: "15 minutes",
        match: { selector: "main" },
      }),

      // Email Routing: point an address at this Worker and subscribe it to a list.
      Source.email({
        inbox: "security@subscriptions.example",
        match: { from: ["oss-security@lists.openwall.com"] },
      }),

      // GitHub repository webhooks, verified with the shared secret.
      Source.webhook({ name: "github", verify: { scheme: "github", secret: "GITHUB_WEBHOOK_SECRET" } }),

      // Anything Cloudflare cannot acquire itself is a custom source that something pushes to:
      // here, posts from security researchers, sent in by a connector you run. See the README.
      Source.custom<{ author: string; text: string; isRepost?: boolean }>({
        name: "researchers",
        match: {
          contains: ["vulnerability", "compromised", "RCE", "CVE-"],
          where: Where.field("data.isRepost").ne(true),
        },
      }),
    ],
    { concurrency: "unbounded" },
  ).pipe(
    Subscription.persist({ retention: "30 days" }),

    // The same advisory arrives by feed, by post and by email. One event, several sources.
    Subscription.deduplicate({ semantic: { threshold: 0.88 } }),

    // Clairic: structured extraction, validated against the schema.
    Stream.mapEffect(Clairic.extract(Vulnerability)),

    // Deterministic, and before any decision model: is this even a package we use?
    Stream.filterEffect(Subscription.step("affects-our-dependencies", affectsOurDependencies)),

    // Clef: a semantic decision, as a score.
    Stream.filterEffect(Clef.matches("Is this a credible vulnerability report that is worth investigating now?", { threshold: 0.6 })),
  ),

  // The agent is this project's own Durable Object. Subscriptions hands it the event and moves on.
  destinations: [
    Destination.agent({
      binding: "SecurityAgent",
      name: "security-agent",
      prompt: [
        "Investigate our exposure to this vulnerability.",
        "Say which of our dependencies are affected and what the fix is.",
        "Propose the change you would make and the tests you would run.",
        "Do not merge or deploy anything.",
      ].join(" "),
    }),
  ],
});
