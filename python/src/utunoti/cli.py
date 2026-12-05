import argparse
import asyncio
from dataclasses import asdict, is_dataclass
from datetime import datetime
import json
import os
import stat
import sys
import tomllib

from platformdirs import user_config_path

from . import Event, RefreshPending, UtuNotiClient, UtuNotiError


_CONFIG_KEYS = ("api_key", "base_url", "cache_dir", "registration_url")


def _config() -> tuple[dict, bool]:
    path = user_config_path("utunoti") / "config.toml"
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        with os.fdopen(os.open(path, flags), "rb") as config:
            info = os.fstat(config.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size > 65536:
                raise UtuNotiError("INVALID_CONFIG")
            raw = config.read(65537)
            if len(raw) > 65536:
                raise UtuNotiError("INVALID_CONFIG")
            data = tomllib.loads(raw.decode("utf-8"))
    except FileNotFoundError:
        return {}, False
    except (OSError, UnicodeError, tomllib.TOMLDecodeError):
        raise UtuNotiError("INVALID_CONFIG") from None
    private = os.name == "posix" and info.st_uid == os.geteuid() and not info.st_mode & 0o077
    for key in _CONFIG_KEYS:
        if key in data and not isinstance(data[key], str):
            raise UtuNotiError("INVALID_CONFIG")
    return data, private


def _settings(args: argparse.Namespace) -> dict:
    config, private = _config()
    key = os.getenv("UTUNOTI_API_KEY")
    if key is None and config.get("api_key"):
        if not private:
            raise UtuNotiError("CONFIG_KEY_PERMISSIONS")
        key = config["api_key"]
    return {
        "api_key": key,
        "base_url": args.base_url or os.getenv("UTUNOTI_BASE_URL") or config.get("base_url"),
        "cache_dir": args.cache_dir or os.getenv("UTUNOTI_CACHE_DIR") or config.get("cache_dir"),
        "registration_url": (args.registration_url or os.getenv("UTUNOTI_REGISTRATION_URL")
                             or config.get("registration_url")),
    }


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        self.print_usage(sys.stderr)
        self.exit(2, "Invalid arguments. Use --help to see available commands.\n")


def _parser() -> argparse.ArgumentParser:
    parser = _Parser(prog="utunoti", description="Query utu-noti video lists and receive notifications")
    parser.add_argument("--base-url", help="utu-noti API base URL")
    parser.add_argument("--cache-dir", help="Local cache directory")
    parser.add_argument("--registration-url", help="utu-noti sign-in URL")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("me", help="Show the authenticated service account")
    commands.add_parser("quota", help="Show the account's video list quota")
    commands.add_parser("resolve", help="Resolve a YouTube channel").add_argument("channel_input")
    commands.add_parser("follow", help="Follow a channel").add_argument("channel_id")
    commands.add_parser("subscriptions", help="List followed channels")
    commands.add_parser("unfollow", help="Unfollow a channel").add_argument("channel_id")
    commands.add_parser("videos", help="List recent videos").add_argument("channel_id")
    commands.add_parser("watch", help="Watch for video events")
    return parser


def _json_default(obj: object):
    if isinstance(obj, datetime):
        return obj.isoformat().replace("+00:00", "Z")
    if is_dataclass(obj):
        return asdict(obj)
    raise TypeError("Cannot serialize the value as JSON.")


def _print_json(value: object) -> None:
    print(json.dumps(value, default=_json_default), flush=True)


async def _run(args: argparse.Namespace) -> int:
    async def emit(event: Event) -> None:
        _print_json({key: val for key, val in asdict(event).items() if val is not None})

    async with UtuNotiClient(**_settings(args)) as client:
        match args.command:
            case "me":
                result = await client.me()
            case "quota":
                result = await client.get_account_quota()
            case "resolve":
                result = await client.resolve_channel(args.channel_input)
            case "follow":
                result = await client.subscribe(args.channel_id)
            case "subscriptions":
                result = {"items": await client.list_subscriptions()}
            case "unfollow":
                await client.unsubscribe(args.channel_id)
                return 0
            case "videos":
                result = await client.get_videos(args.channel_id)
                if isinstance(result, RefreshPending):
                    raise UtuNotiError(result.code, status=202, retry_at=result.retry_at)
            case "watch":
                await client.watch(emit)
                return 0
        _print_json(result)
        return 0


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        return asyncio.run(_run(args))
    except KeyboardInterrupt:
        return 0 if args.command == "watch" else 1
    except UtuNotiError as error:
        print(f"{error.code} {error}", file=sys.stderr)
        if error.registration_url:
            print(error.registration_url, file=sys.stderr)
        if error.retry_at is not None:
            print(f"retry_at {error.retry_at.isoformat()}", file=sys.stderr)
        return 2 if error.code == "INVALID_ARGUMENT" and error.status is None else 1
    except OSError:
        print("OUTPUT_ERROR Could not write output.", file=sys.stderr)
        return 1
