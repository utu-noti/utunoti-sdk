"""Opt-in smoke test of the Rust core's loopback-only --demo mode."""

import argparse
import asyncio
from contextlib import closing, suppress
import os
from pathlib import Path
import re
import sqlite3
import time
from tempfile import TemporaryDirectory


from utunoti import RefreshPending, UtuNotiClient, UtuNotiError


CHANNEL = "UC0000000000000000000001"
SIGNUP = "https://membership.example.invalid/login"


async def boot(binary: Path, workspace: Path):
    core = await asyncio.create_subprocess_exec(
        str(binary), "--demo",
        env={
            "PATH": os.environ.get("PATH", ""),
            "NO_COLOR": "1",
            "RUST_LOG": "info",
            "UTUNOTI_BIND": "127.0.0.1:0",
            "UTUNOTI_DATABASE": str(workspace / "core.sqlite3"),
            "UTUNOTI_WEBSITE_URL": SIGNUP.removesuffix("/login"),
        },
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
    )
    api_key = None
    address = None
    try:
        async with asyncio.timeout(20):
            assert core.stdout is not None
            while not (api_key and address):
                line = await core.stdout.readline()
                if not line:
                    raise RuntimeError("The synthetic core exited before startup completed.")
                if line.startswith(b"demo_api_key="):
                    api_key = line.split(b"=", 1)[1].strip().decode()
                if b"UtuNoti HTTP listener ready" in line:
                    found = re.search(rb"127\.0\.0\.1:[0-9]+", line)
                    if found:
                        address = found[0].decode()
        return core, api_key, f"http://{address}"
    except BaseException:
        await stop(core)
        raise


async def stop(core: asyncio.subprocess.Process):
    if core.returncode is None:
        core.terminate()
    try:
        await asyncio.wait_for(core.communicate(), timeout=10)
    except TimeoutError:
        core.kill()
        await core.communicate()


def cursor_in(cache: Path) -> str | None:
    database = cache / "state.sqlite3"
    if not database.exists():
        return None
    with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)) as db:
        row = db.execute("SELECT cursor FROM notification_stream").fetchone()
    return row[0] if row else None


async def check_watch(client: UtuNotiClient, cache: Path, expected: str | None) -> str:
    async def handler(event):
        # The --demo server only seeds its baseline video before following.
        raise AssertionError(f"Unexpected demo event type: {event.type}")

    watch = asyncio.create_task(client.watch(handler))
    try:
        async with asyncio.timeout(10):
            while True:
                if watch.done():
                    await watch
                    raise AssertionError("Watch ended before the smoke check completed.")
                cursor = cursor_in(cache)
                if cursor is not None:
                    if expected is None:
                        return cursor
                    assert cursor == expected
                    with closing(sqlite3.connect(cache / "state.sqlite3")) as db:
                        if db.execute("SELECT COUNT(*) FROM smoke_ready").fetchone()[0]:
                            return cursor
                await asyncio.sleep(0.05)
    finally:
        watch.cancel()
        with suppress(asyncio.CancelledError):
            await watch


def core_list_statuses(workspace: Path) -> list[tuple[int, int]]:
    database = workspace / "core.sqlite3"
    with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)) as db:
        return db.execute(
            "SELECT status, charged FROM access_log WHERE route = 'list' ORDER BY seq"
        ).fetchall()


async def check(binary: Path, workspace: Path):
    core, api_key, base = await boot(binary, workspace)
    cache = workspace / "sdk"
    try:
        async with UtuNotiClient(api_key="", base_url=base, cache_dir=cache) as unauthenticated:
            try:
                await unauthenticated.me()
            except UtuNotiError as error:
                assert (error.status, error.code, error.registration_url) == (401, "API_KEY_REQUIRED", SIGNUP)
            else:
                raise AssertionError("Core accepted missing API key.")
        offset = 0
        async with UtuNotiClient(
            api_key=api_key, base_url=base, cache_dir=cache, timeout=3,
            wall_clock=lambda: time.time() + offset,
        ) as client:
            identity = await client.me()
            assert identity.environment_id and identity.account_id and identity.notification_stream_id
            assert (await client.resolve_channel(CHANNEL)).channel_id == CHANNEL
            assert (await client.subscribe(CHANNEL)).channel_id == CHANNEL
            before = await client.get_account_quota()
            assert before.limit > 0 and before.used == 0 and before.remaining == before.limit
            # Six concurrent calls exceed the demo core's five-request-per-second
            # cap without the SDK's outbound pacing.
            subscriptions = await asyncio.gather(*(client.list_subscriptions() for _ in range(6)))
            assert all([entry.channel_id for entry in items] == [CHANNEL] for items in subscriptions)
            async with asyncio.timeout(20):
                while True:
                    videos = await client.get_videos(CHANNEL)
                    if not isinstance(videos, RefreshPending):
                        break
                    await asyncio.sleep(0.2)
            assert videos.items and videos.items[0].title == "Synthetic public video"
            assert await client.get_videos(CHANNEL) == videos
            after_cache_hit = await client.get_account_quota()
            assert after_cache_hit.used == before.used + 1
            assert after_cache_hit.remaining == before.remaining - 1
            offset = 61
            assert await client.get_videos(CHANNEL) == videos
            after_revalidation = await client.get_account_quota()
            assert after_revalidation.used == before.used + 2
            assert after_revalidation.remaining == before.remaining - 2
            first_cursor = await check_watch(client, cache, None)
            with closing(sqlite3.connect(cache / "state.sqlite3")) as db, db:
                db.executescript("""
                    CREATE TABLE smoke_ready (cursor TEXT NOT NULL);
                    CREATE TRIGGER smoke_resume AFTER UPDATE ON notification_stream
                    BEGIN INSERT INTO smoke_ready VALUES (new.cursor); END;
                """)
            await check_watch(client, cache, first_cursor)
            await client.unsubscribe(CHANNEL)
            await client.unsubscribe(CHANNEL)
            assert not await client.list_subscriptions()
            async with asyncio.timeout(40):
                while True:
                    charged = [record for record in core_list_statuses(workspace) if record[1]]
                    if len(charged) >= 2:
                        break
                    await asyncio.sleep(0.2)
            assert charged == [(200, 1), (304, 1)]
        print("Rust demo smoke passed: quota, pacing, identity, tracking, videos 200/304, WebSocket resume")
    finally:
        await stop(core)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("core_binary", type=Path)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="utunoti-core-smoke-") as work:
        asyncio.run(check(args.core_binary.resolve(strict=True), Path(work)))
