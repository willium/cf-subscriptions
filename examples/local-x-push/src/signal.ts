/** Raw notification captured from x.com in the local browser. */
export interface RawXNotification {
  readonly title: string;
  readonly body: string;
  readonly url?: string;
  readonly tag?: string;
  readonly receivedAt?: string;
}

/** One message of the bridge's stream: a notification, as every subscription sees it. */
export interface XSignal {
  /** The notification's tag, or the post's URL. The same post announced twice is one observation. */
  readonly id?: string;
  readonly title: string;
  readonly text: string;
  readonly handle?: string;
  readonly url?: string;
  readonly receivedAt?: string;
}

/** Extracts an `@handle` from an x.com notification title such as `"Deadline (@DEADLINE) posted"`. */
export function extractHandle(title: string): string | undefined {
  const match = /@([A-Za-z0-9_]{1,15})\b/.exec(title);
  return match ? `@${match[1]!.toLowerCase()}` : undefined;
}

/** A browser push notification as a message of the stream. */
export function toSignal(notification: RawXNotification): XSignal {
  const handle = extractHandle(notification.title);
  const url = notification.url && /^https?:\/\//i.test(notification.url) ? notification.url : undefined;
  const id = notification.tag || url;
  return {
    ...(id ? { id } : {}),
    title: notification.title.trim(),
    text: notification.body.trim(),
    ...(handle ? { handle } : {}),
    ...(url ? { url } : {}),
    ...(notification.receivedAt ? { receivedAt: notification.receivedAt } : {}),
  };
}
