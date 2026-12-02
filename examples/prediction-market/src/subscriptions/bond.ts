import { Effect, Schema, Stream } from "effect";
import { Clairic, Clef, Destination, type Observation, Source, type SourceStream, Subscription } from "cf-subscriptions";
import { hostKey, nameKey } from "../names";

/**
 * Whose word counts. The bot trusts where something came from, not what its text claims: a fan
 * blog saying "it's official" is still a fan blog. Keys are outlet keys (see `outletOf`).
 */
const officialOutlets = new Set(["007"]);
const trustedOutlets = new Set(["deadline", "variety", "hollywoodreporter", "thewrap", "reuters", "apnews", "bbc", "guardian", "theguardian", "empire", "puck"]);

/** Social accounts, mapped to the outlet they speak for, so a post and an article count once. */
const accounts: Readonly<Record<string, string>> = { "@007": "007", "@deadline": "deadline", "@variety": "variety", "@thr": "hollywoodreporter" };

/** What Clairic is asked to pull out of each story or post. */
export const CastingNews = Schema.Struct({
  actor: Schema.optional(
    Schema.String.annotate({ description: "Full name of the actor this says has been, or will be, cast as James Bond. Empty if no single actor is named." }),
  ),
  claim: Schema.Literals(["announced", "reported", "rumoured", "denied", "none"]).annotate({
    description: [
      "announced: the studio or producers have named the actor.",
      "reported: a news outlet says, on its own sourcing, that the actor has been cast or is in final talks.",
      "rumoured: speculation, betting odds, fan casting or an actor being asked about it.",
      "denied: the actor, their representatives or the studio say it is not them.",
      "none: it is not about who plays Bond.",
    ].join(" "),
  }),
  headline: Schema.String.annotate({ description: "The headline, or the first sentence if there is none" }),
});
export type CastingNews = typeof CastingNews.Type;

/** A story that names an actor, with who published it. */
interface Report extends CastingNews {
  readonly actor: string;
  readonly outlet: string;
  readonly official: boolean;
  readonly url?: string;
}

/** What the bot receives. */
export interface CastingSignal {
  readonly actor: string;
  /** Named by the franchise itself. */
  readonly official: boolean;
  /** Distinct trusted outlets that have reported this actor in the last 48 hours, this one included. */
  readonly outlets: number;
  readonly outlet: string;
  readonly headline: string;
  readonly url?: string;
}

/**
 * Who published an observation. Posts pushed to the custom source carry the account in
 * `metadata.from`. Google News items link to news.google.com, so the outlet is the suffix of the
 * title ("... - Variety"); everything else is the site's host.
 */
const outletOf = (observation: Observation): string => {
  const from = observation.metadata.from;
  if (typeof from === "string") return accounts[from.toLowerCase()] ?? from.toLowerCase();
  const host = observation.url ? new URL(observation.url).hostname : "unknown";
  if (host === "news.google.com") {
    const title = String(observation.metadata.title ?? "");
    const suffix = title.lastIndexOf(" - ");
    return suffix === -1 ? "google-news" : nameKey(title.slice(suffix + 3));
  }
  return hostKey(host);
};

const attribute = (news: CastingNews) =>
  Effect.map(Subscription.observation, (observation): Report | false => {
    if (!news.actor || (news.claim !== "announced" && news.claim !== "reported")) return false;
    const outlet = outletOf(observation);
    if (!officialOutlets.has(outlet) && !trustedOutlets.has(outlet)) return false;
    const official = news.claim === "announced" && officialOutlets.has(outlet);
    return { ...news, actor: news.actor, outlet, official, url: observation.url };
  });

const sources: ReadonlyArray<SourceStream> = [
  // The trade press breaks casting news first. A market reprices within seconds of an
  // announcement, so these are polled every minute, and anything faster comes in as a push.
  Source.rss({
    urls: ["https://deadline.com/feed/", "https://variety.com/feed/", "https://www.hollywoodreporter.com/feed/"],
    every: "1 minute",
    match: { contains: ["Bond", "007"] },
  }),

  // Everyone else, through a Google News search.
  Source.rss({
    url: "https://news.google.com/rss/search?q=%22James+Bond%22+cast&hl=en-US&gl=US&ceid=US:en",
    every: "1 minute",
  }),

  // The franchise's own news page. Only the article list matters, not the rest of the page.
  Source.web({ url: "https://www.007.com/news/", every: "1 minute", match: { selector: "main" } }),

  // Posts from social accounts, pushed in by a connector you run: Subscriptions does not wrap X.
  // The connector sets metadata.from to the account's handle.
  Source.custom<{ text: string }>({ name: "social", match: { contains: ["Bond", "007"] } }),
];

/**
 * Subscribes to the trade press, the franchise's own site and posts pushed in from social accounts for
 * the casting of the next James Bond, and wakes the bot when an actor is either announced by the
 * franchise or reported by at least two outlets.
 */
export default Subscription.define("next-james-bond", {
  stream: Stream.mergeAll(sources, { concurrency: "unbounded" }).pipe(
    Subscription.persist({ retention: "90 days" }),
    Subscription.deduplicate(),

    // Clef-flash: a cheap first look, so Clairic only reads stories about casting Bond. Many
    // stories that mention Bond are about something else: box office, the director, a game.
    Stream.filterEffect(Clef.matches("Is this about which actor will play James Bond next?", { model: "clef-flash", threshold: 0.6, label: "about-bond-casting" })),

    // Clairic: who, and how firm the claim is.
    Stream.mapEffect(Clairic.extract(CastingNews)),

    // Deterministic from here on. Rumours, denials, stories that name nobody and outlets we do
    // not trust stop here.
    Stream.mapEffect(Subscription.step("trusted-report-of-an-actor", attribute)),
    Stream.filter((report): report is Report => report !== false),

    // How many different outlets have reported this actor recently.
    Subscription.count({ name: "outlets", key: (report: Report) => nameKey(report.actor), distinct: (report) => report.outlet, within: "48 hours" }),

    // Official, or corroborated. One outlet's exclusive is not enough to trade on.
    Stream.filterEffect(Subscription.step("official-or-corroborated", ({ value, count }) => Effect.succeed(value.official || count >= 2))),

    Stream.map(({ value, count }): CastingSignal => ({
      actor: value.actor,
      official: value.official,
      outlets: count,
      outlet: value.outlet,
      headline: value.headline,
      url: value.url,
    })),
  ),

  // The bot is this Worker's own Durable Object. Subscriptions hands it the signal and moves on.
  destinations: [Destination.agent({ binding: "BondTrader", name: "next-james-bond" })],
});
