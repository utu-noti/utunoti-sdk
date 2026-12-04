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
class RefreshPending:
    retry_at: datetime
    code: Literal["LIST_REFRESH_PENDING"] = "LIST_REFRESH_PENDING"


@dataclass(frozen=True)
class Event:
    event_id: str
    type: Literal["video.published", "video.updated", "channel.list_changed"]
    channel_id: str
    observed_at: datetime
    video_id: str | None = None
    published_at: datetime | None = None
    list_version: str | None = None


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
    return VideoList(channel_id, tuple(
        Video(
            field(video, "video_id"),
            field(video, "title", empty=True),
            utc_time(video.get("published_at")),
            field(video, "url"),
        )
        for video in items(body)
    ))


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
