from dataclasses import dataclass
from datetime import datetime, timezone
import re
from typing import Literal


@dataclass(frozen=True)
class Identity:
    environment_id: str
    account_id: str
    notification_stream_id: str

    @property
    def account(self) -> tuple[str, str]:
        return self.environment_id, self.account_id

    @property
    def stream(self) -> tuple[str, str, str]:
        return *self.account, self.notification_stream_id


@dataclass(frozen=True)
class Channel:
    channel_id: str
    title: str


@dataclass(frozen=True)
class AccountQuota:
    phase: str
    window_start: datetime
    reset_at: datetime
    observed_at: datetime
    limit: int
    used: int
    remaining: int


@dataclass(frozen=True)
class Subscription(Channel):
    subscribed_at: datetime


@dataclass(frozen=True)
class Video:
    video_id: str
    title: str
    published_at: datetime
    url: str


@dataclass(frozen=True)
class VideoList:
    channel_id: str
    items: tuple[Video, ...]


@dataclass(frozen=True)
class VideoPage:
    channel_id: str
    items: tuple[Video, ...]
    next_cursor: str | None
    change_cursor: str
    history_status: str


@dataclass(frozen=True)
class VideoChange:
    sequence: str
    video_id: str
    operation: Literal["upsert", "remove"]
    reason: str
    item: Video | None


@dataclass(frozen=True)
class VideoChanges:
    channel_id: str
    items: tuple[VideoChange, ...]
    next_cursor: str
    has_more: bool
    refresh_required: bool


@dataclass(frozen=True)
class RefreshPending:
    retry_at: datetime
    code: Literal["LIST_REFRESH_PENDING"] = "LIST_REFRESH_PENDING"


EventType = Literal["video.published", "video.updated"]


@dataclass(frozen=True)
class Event:
    event_id: str
    type: EventType | Literal["channel.list_changed"]
    channel_id: str
    observed_at: datetime
    video_id: str | None = None
    published_at: datetime | None = None
    list_version: str | None = None


@dataclass(frozen=True)
class RecoveryGap:
    reason: Literal["history_unavailable"]
    available_since: datetime


@dataclass(frozen=True)
class EventPage:
    events: tuple[Event, ...]
    next_cursor: str | None
    has_more: bool
    gap: RecoveryGap | None


def field(body: dict, key: str, *, empty: bool = False) -> str:
    value = body.get(key)
    if not isinstance(value, str) or (not value and not empty):
        raise ValueError(key)
    return value


def object_value(value: object) -> dict:
    if not isinstance(value, dict):
        raise ValueError("object")
    return value


def items(body: dict) -> list[dict]:
    value = body.get("items")
    if not isinstance(value, list):
        raise ValueError("items")
    return [object_value(item) for item in value]


def utc_time(value: object) -> datetime:
    if not isinstance(value, str) or not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}"
        r"(?:\.[0-9]+)?(?:[Zz]|\+00:00)",
        value,
    ):
        raise ValueError("UTC timestamp")
    return datetime.fromisoformat(value[:-1] + "Z" if value.endswith("z") else value)


def timestamp(value: object) -> float | None:
    try:
        return utc_time(value).timestamp()
    except (ValueError, OverflowError, OSError):
        return None


def as_utc(seconds: float) -> datetime:
    return datetime.fromtimestamp(seconds, timezone.utc)


def channel(body: dict) -> Channel:
    channel_id = field(body, "channel_id")
    if not valid_channel(channel_id):
        raise ValueError("channel_id")
    return Channel(channel_id, field(body, "title", empty=True) or channel_id)


def account_quota(body: dict) -> AccountQuota:
    def count(key: str) -> int:
        value = body.get(key)
        if type(value) is not int or value < 0:
            raise ValueError(key)
        return value

    return AccountQuota(
        phase=field(body, "phase"),
        window_start=utc_time(body.get("window_start")),
        reset_at=utc_time(body.get("reset_at")),
        observed_at=utc_time(body.get("observed_at")),
        limit=count("limit"),
        used=count("used"),
        remaining=count("remaining"),
    )


def subscription(body: dict) -> Subscription:
    result = channel(body)
    return Subscription(result.channel_id, result.title, utc_time(body.get("subscribed_at")))


def videos(body: dict, channel_id: str) -> VideoList:
    if field(body, "channel_id") != channel_id:
        raise ValueError("channel_id")
    return VideoList(channel_id, tuple(map(video_item, items(body))))


def video_item(body: dict) -> Video:
    return Video(
        field(body, "video_id"),
        field(body, "title", empty=True),
        utc_time(body.get("published_at")),
        field(body, "url"),
    )


def video_page(body: dict, channel_id: str) -> VideoPage:
    result = videos(body, channel_id)
    cursor = body.get("next_cursor")
    if (len(result.items) > 50 or "next_cursor" not in body
        or (cursor is not None and (not isinstance(cursor, str) or not cursor))):
        raise ValueError("video page")
    return VideoPage(
        channel_id, result.items, cursor, field(body, "change_cursor"), field(body, "history_status"),
    )


def video_changes(body: dict, channel_id: str) -> VideoChanges:
    raw_items = items(body)
    if (field(body, "channel_id") != channel_id or len(raw_items) > 50
        or type(body.get("has_more")) is not bool or type(body.get("refresh_required")) is not bool):
        raise ValueError("video changes")
    changes = []
    for raw in raw_items:
        sequence = field(raw, "sequence")
        if event_sequence(sequence) == 0:
            raise ValueError("video sequence")
        video_id = field(raw, "video_id")
        operation = field(raw, "operation")
        if operation not in ("upsert", "remove") or "item" not in raw:
            raise ValueError("video change")
        item = video_item(object_value(raw["item"])) if operation == "upsert" else None
        if (item is not None and item.video_id != video_id) or (item is None and raw["item"] is not None):
            raise ValueError("video change item")
        changes.append(VideoChange(sequence, video_id, operation, field(raw, "reason"), item))
    return VideoChanges(channel_id, tuple(changes), field(body, "next_cursor"),
                        body["has_more"], body["refresh_required"])


def valid_channel(channel_id: str) -> bool:
    return isinstance(channel_id, str) and re.fullmatch(r"UC[A-Za-z0-9_-]{22}", channel_id) is not None


def event(body: dict) -> Event:
    kind = field(body, "type")
    event_id = field(body, "event_id")
    channel_id = field(body, "channel_id")
    observed_at = utc_time(body.get("observed_at"))
    if not valid_channel(channel_id):
        raise ValueError("channel_id")
    if kind in ("video.published", "video.updated"):
        return Event(
            event_id, kind, channel_id, observed_at,
            video_id=field(body, "video_id"),
            published_at=utc_time(body.get("published_at")),
        )
    if kind == "channel.list_changed":
        return Event(event_id, kind, channel_id, observed_at, list_version=field(body, "list_version"))
    raise ValueError("event type")


def event_sequence(value: object) -> int:
    if not isinstance(value, str) or not re.fullmatch(r"0|[1-9][0-9]{0,19}", value):
        raise ValueError("event sequence")
    return int(value)


def event_page(body: dict) -> EventPage:
    raw_events = body.get("events")
    has_more = body.get("has_more")
    cursor = body.get("next_cursor")
    if ("next_cursor" not in body or not isinstance(raw_events, list) or len(raw_events) > 100
        or type(has_more) is not bool
        or (cursor is not None and (not isinstance(cursor, str) or not cursor))
        or ((raw_events or has_more) and cursor is None)):
        raise ValueError("event page")
    events = tuple(event(object_value(item)) for item in raw_events)
    if any(item.type == "channel.list_changed" for item in events):
        raise ValueError("event type")
    if "gap" not in body:
        raise ValueError("gap")
    raw_gap = body["gap"]
    gap = None
    if raw_gap is not None:
        details = object_value(raw_gap)
        if details.get("reason") != "history_unavailable":
            raise ValueError("gap reason")
        gap = RecoveryGap("history_unavailable", utc_time(details.get("available_since")))
    return EventPage(events, cursor, has_more, gap)
