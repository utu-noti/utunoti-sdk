export interface Identity {
  readonly environment_id: string;
  readonly account_id: string;
  readonly notification_stream_id: string;
}

export interface Channel {
  readonly channel_id: string;
  readonly title: string;
}

export interface Subscription extends Channel {
  readonly subscribed_at: string;
}

export interface AccountQuota {
  readonly phase: string;
  readonly window_start: string;
  readonly reset_at: string;
  readonly observed_at: string;
  readonly limit: number;
  readonly used: number;
  readonly remaining: number;
}

export interface Video {
  readonly video_id: string;
  readonly title: string;
  readonly published_at: string;
  readonly url: string;
}

export interface VideoList {
  readonly channel_id: string;
  readonly items: readonly Video[];
}

export interface VideoPage extends VideoList {
  readonly next_cursor: string | null;
  readonly change_cursor: string;
  readonly history_status: string;
}

export interface VideoChange {
  readonly sequence: string;
  readonly video_id: string;
  readonly operation: "upsert" | "remove";
  readonly reason: string;
  readonly item: Video | null;
}

export interface VideoChanges {
  readonly channel_id: string;
  readonly items: readonly VideoChange[];
  readonly next_cursor: string;
  readonly has_more: boolean;
  readonly refresh_required: boolean;
}

export interface RefreshPending {
  readonly code: "LIST_REFRESH_PENDING";
  readonly retry_at: string;
}

interface EventBase {
  readonly event_id: string;
  readonly channel_id: string;
  readonly observed_at: string;
}

export type EventType = "video.published" | "video.updated";

export interface VideoEvent extends EventBase {
  readonly type: EventType;
  readonly video_id: string;
  readonly published_at: string;
}

export interface ListChangedEvent extends EventBase {
  readonly type: "channel.list_changed";
  readonly list_version: string;
}

export type NotificationEvent = VideoEvent | ListChangedEvent;

export interface RecoveryGap {
  readonly reason: "history_unavailable";
  readonly available_since: string;
}

export interface EventPage {
  readonly events: readonly VideoEvent[];
  readonly next_cursor: string | null;
  readonly has_more: boolean;
  readonly gap: RecoveryGap | null;
}

export type EventBoundaries = ReadonlyMap<EventType, bigint>;

export interface EventConfiguration {
  readonly resumeCursor: string;
  readonly enabledAfter: EventBoundaries;
}
export type JsonObject = Record<string, unknown>;
export function validChannelId(value: unknown): value is string {
  return typeof value === "string" && value.length === 24 && /^UC[A-Za-z0-9_-]{22}$/.test(value);
}

export function object(value: unknown): JsonObject {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new TypeError("Expected an object");
  }
  return value as JsonObject;
}

export function field(body: JsonObject, key: string, allowEmpty = false): string {
  const value = body[key];
  if (typeof value !== "string" || (!allowEmpty && !value)) throw new TypeError(key);
  return value;
}

export function items(body: JsonObject): JsonObject[] {
  if (!Array.isArray(body.items)) throw new TypeError("items");
  return body.items.map(object);
}

export function utcTimestamp(value: unknown): number | undefined {
  if (typeof value !== "string" ||
      !/^[0-9]{4}-[0-9]{2}-[0-9]{2}T(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](?:\.[0-9]+)?(?:Z|\+00:00)$/i.test(value)) {
    return;
  }
  const epoch = Date.parse(value);
  if (!Number.isFinite(epoch) || new Date(epoch).toISOString().slice(0, 10) !== value.slice(0, 10)) return;
  return epoch;
}

function utcField(body: JsonObject, key: string): string {
  const value = field(body, key);
  if (utcTimestamp(value) === undefined) throw new TypeError(key);
  return value;
}

function count(body: JsonObject, key: string): number {
  const value = body[key];
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) throw new TypeError(key);
  return value;
}

export function identity(body: JsonObject): Identity {
  return {
    environment_id: field(body, "environment_id"),
    account_id: field(body, "account_id"),
    notification_stream_id: field(body, "notification_stream_id"),
  };
}

export function channel(body: JsonObject): Channel {
  const channel_id = field(body, "channel_id");
  if (!validChannelId(channel_id)) throw new TypeError("channel_id");
  return { channel_id, title: field(body, "title", true) || channel_id };
}

export function subscription(body: JsonObject): Subscription {
  return { ...channel(body), subscribed_at: utcField(body, "subscribed_at") };
}

export function quota(body: JsonObject): AccountQuota {
  return {
    phase: field(body, "phase"),
    window_start: utcField(body, "window_start"),
    reset_at: utcField(body, "reset_at"),
    observed_at: utcField(body, "observed_at"),
    limit: count(body, "limit"),
    used: count(body, "used"),
    remaining: count(body, "remaining"),
  };
}

export function videos(body: JsonObject, channelId: string): VideoList {
  if (field(body, "channel_id") !== channelId) throw new TypeError("channel_id");
  return { channel_id: channelId, items: items(body).map(videoItem) };
}

function videoItem(body: JsonObject): Video {
  return {
    video_id: field(body, "video_id"),
    title: field(body, "title", true),
    published_at: utcField(body, "published_at"),
    url: field(body, "url"),
  };
}

export function videoPage(body: JsonObject, channelId: string): VideoPage {
  const list = videos(body, channelId);
  const { next_cursor } = body;
  if (list.items.length > 50 || (next_cursor !== null && (typeof next_cursor !== "string" || !next_cursor))) {
    throw new TypeError("video page");
  }
  return { ...list, next_cursor, change_cursor: field(body, "change_cursor"), history_status: field(body, "history_status") };
}

export function videoChanges(body: JsonObject, channelId: string): VideoChanges {
  const { has_more, refresh_required } = body;
  const raw = items(body);
  if (field(body, "channel_id") !== channelId || raw.length > 50 ||
      typeof has_more !== "boolean" || typeof refresh_required !== "boolean") {
    throw new TypeError("video changes");
  }
  const changes: VideoChange[] = raw.map((change) => {
    const sequence = field(change, "sequence");
    if (eventSequence(sequence) === 0n) throw new TypeError("video sequence");
    const video_id = field(change, "video_id");
    const { operation } = change;
    if (operation !== "upsert" && operation !== "remove") throw new TypeError("video operation");
    const item = operation === "upsert" ? videoItem(object(change.item)) : null;
    if (item === null ? change.item !== null : item.video_id !== video_id) throw new TypeError("video change item");
    return { sequence, video_id, operation, reason: field(change, "reason"), item };
  });
  return { channel_id: channelId, items: changes, next_cursor: field(body, "next_cursor"), has_more, refresh_required };
}

export function event(body: JsonObject): NotificationEvent {
  const type = field(body, "type");
  const base = {
    event_id: field(body, "event_id"),
    channel_id: field(body, "channel_id"),
    observed_at: utcField(body, "observed_at"),
  };
  if (!validChannelId(base.channel_id)) throw new TypeError("channel_id");
  switch (type) {
    case "video.published":
    case "video.updated":
      return { ...base, type, video_id: field(body, "video_id"), published_at: utcField(body, "published_at") };
    case "channel.list_changed":
      return { ...base, type, list_version: field(body, "list_version") };
    default:
      throw new TypeError("type");
  }
}

export function eventSequence(value: unknown): bigint {
  if (typeof value !== "string" || !/^(?:0|[1-9][0-9]{0,19})$/.test(value)) {
    throw new TypeError("event sequence");
  }
  return BigInt(value);
}

export function eventConfiguration(
  body: JsonObject, consumerId: string, eventTypes: readonly EventType[],
): EventConfiguration {
  const enabled = object(body.enabled_after);
  if (body.consumer_id !== consumerId || Object.keys(enabled).length !== eventTypes.length) {
    throw new TypeError("consumer configuration");
  }
  return {
    resumeCursor: field(body, "resume_cursor"),
    enabledAfter: new Map(eventTypes.map((type) => [type, eventSequence(enabled[type])])),
  };
}

export function eventPage(body: JsonObject): EventPage {
  const { events, next_cursor, has_more, gap } = body;
  if (!Array.isArray(events) || events.length > 100 || typeof has_more !== "boolean" ||
      (next_cursor !== null && (typeof next_cursor !== "string" || !next_cursor)) ||
      ((events.length || has_more) && next_cursor === null)) {
    throw new TypeError("event page");
  }
  const videoEvents = events.map((item) => {
    const notification = event(object(item));
    if (notification.type === "channel.list_changed") throw new TypeError("event type");
    return notification;
  });
  let recoveryGap: RecoveryGap | null = null;
  if (gap !== null) {
    const value = object(gap);
    if (value.reason !== "history_unavailable") throw new TypeError("gap reason");
    recoveryGap = { reason: value.reason, available_since: utcField(value, "available_since") };
  }
  return { events: videoEvents, next_cursor, has_more, gap: recoveryGap };
}
