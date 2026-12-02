/** Name of the shared push source fed by the local Mac bridge. */
export const X_SOURCE_NAME = "x-notifications";

/** Raw notification captured from x.com in the local browser. */
export interface RawXNotification {
  readonly title: string;
  readonly body: string;
  readonly url?: string;
  readonly tag?: string;
  readonly receivedAt?: string;
}

/** Structured payload stored on each observation from the local x.com bridge. */
export interface XSignal {
  readonly title: string;
  readonly text: string;
  readonly handle?: string;
  readonly url?: string;
}

/** Extracts an `@handle` from an x.com notification title such as `"Deadline (@DEADLINE) posted"`. */
export function extractHandle(title: string): string | undefined {
  const match = /@([A-Za-z0-9_]{1,15})\b/.exec(title);
  return match ? `@${match[1]!.toLowerCase()}` : undefined;
}

/** Normalizes a browser push notification into the body accepted by `POST /v1/push/x-notifications`. */
export function toPushPayload(notification: RawXNotification) {
  const handle = extractHandle(notification.title);
  const url = notification.url && /^https?:\/\//i.test(notification.url) ? notification.url : undefined;
  const json: XSignal = {
    title: notification.title.trim(),
    text: notification.body.trim(),
    ...(handle ? { handle } : {}),
    ...(url ? { url } : {}),
  };
  return {
    itemKey: notification.tag || url || undefined,
    url,
    publishedAt: notification.receivedAt,
    json,
    metadata: {
      ...(handle ? { from: handle } : {}),
      title: json.title,
    },
  };
}
