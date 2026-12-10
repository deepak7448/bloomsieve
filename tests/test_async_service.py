"""Tests for AsyncBloomFilterService.

The unit tests use an in-memory async stand-in for redis.asyncio.  The live tests
(``BLOOMSIEVE_REDIS_URL`` set) run the replication scenarios with real Redis,
mixing async and sync hosts on one filter.  Coroutines run with ``asyncio.run``
so no pytest plugin is needed.
"""

import asyncio
import os
import time
import uuid
from types import SimpleNamespace

import pytest
from redis.exceptions import ConnectionError
from test_service import FakeBloomRedis

from bloomsieve import AsyncBloomFilterService, BloomFilterService


class AsyncFakeBloomRedis:
    """Async front for FakeBloomRedis, with an optional delay per call."""

    def __init__(self, delay=0.0):
        self.sync = FakeBloomRedis()
        self.delay = delay
        self.calls = self.sync.calls

    async def _call(self, method, *args, **kwargs):
        if self.delay:
            await asyncio.sleep(self.delay)
        return getattr(self.sync, method)(*args, **kwargs)

    async def execute_command(self, *args):
        return await self._call("execute_command", *args)

    async def delete(self, *names):
        return await self._call("delete", *names)

    async def rename(self, src, dst):
        return await self._call("rename", src, dst)

    def pipeline(self, transaction=True):
        return _AsyncFakePipeline(self)


class _AsyncFakePipeline:
    def __init__(self, redis):
        self.redis = redis
        self.queued = []

    def execute_command(self, *args):
        self.queued.append(args)
        return self

    async def execute(self):
        return [await self.redis.execute_command(*args) for args in self.queued]


def run(coro):
    return asyncio.run(coro)


def local_service(client, tmp_path, **kwargs):
    kwargs.setdefault("replicate", False)
    return AsyncBloomFilterService(client, 1000, 0.01, use_mmap=True, mmap_dir=str(tmp_path), **kwargs)


class TestAsyncService:
    def test_roundtrip_and_local_negatives(self, tmp_path):
        async def main():
            fake = AsyncFakeBloomRedis()
            async with local_service(fake, tmp_path) as svc:
                assert await svc.create_filter("users") is True
                assert await svc.add("users", "alice") is True
                assert await svc.add_many("users", ["bob", "carol"]) is True
                assert await svc.exists("users", "alice") is True
                before = len(fake.calls)
                assert await svc.exists("users", "nobody") is False  # answered by the mirror
                assert await svc.exists_many("users", ["bob", "nobody", "carol"]) == [True, False, True]
                assert fake.calls[before:].count("BF.EXISTS") == 0
                assert svc._mirrors  # open while in use
            assert not svc._mirrors  # closed by the context manager

        run(main())

    def test_rebuild_swap_delete(self, tmp_path):
        async def main():
            fake = AsyncFakeBloomRedis()
            svc = local_service(fake, tmp_path)
            await svc.create_filter("live")
            await svc.add("live", "old")
            assert await svc.rebuild("temp", ["new"])
            assert await svc.swap("temp", "live")
            assert await svc.exists("live", "new") is True
            assert await svc.exists("live", "old") is False
            assert await svc.delete_filter("live") is True
            assert await svc.swap("missing", "live") is False
            await svc.close()

        run(main())

    def test_mark_synced_is_synchronous(self, tmp_path):
        svc = local_service(AsyncFakeBloomRedis(), tmp_path)
        svc._init_mmap("f")
        assert svc.mark_synced("f") is True

    def test_on_error(self, tmp_path):
        class Down(AsyncFakeBloomRedis):
            async def execute_command(self, *args):
                raise ConnectionError("down")

        async def main():
            present = AsyncBloomFilterService(Down(), replicate=False)
            assert await present.exists("f", "x") is True
            assert await present.add("f", "x") is False
            absent = AsyncBloomFilterService(Down(), replicate=False, on_error="assume_absent")
            assert await absent.exists("f", "x") is False
            raising = AsyncBloomFilterService(Down(), replicate=False, on_error="raise")
            with pytest.raises(ConnectionError):
                await raising.exists("f", "x")
            with pytest.raises(ConnectionError):
                await raising.get_info("f")

        run(main())

    def test_redis_calls_do_not_block_the_event_loop(self, tmp_path):
        async def main():
            svc = AsyncBloomFilterService(AsyncFakeBloomRedis(delay=0.05), replicate=False)
            started = time.perf_counter()
            results = await asyncio.gather(*(svc.exists("f", f"item-{i}") for i in range(20)))
            elapsed = time.perf_counter() - started
            assert results == [False] * 20
            assert elapsed < 0.5  # 20 x 50 ms would be 1 s if the calls ran one after another

        run(main())

    def test_cancellation_releases_the_sync_lock(self, tmp_path):
        class Hanging(AsyncFakeBloomRedis):
            def __init__(self):
                super().__init__()
                self.release = asyncio.Event()

            def register_script(self, source):
                return None

            def pipeline(self, transaction=True):
                outer = self

                class P(_AsyncFakePipeline):
                    def hmget(self, *args):
                        return self

                    def xread(self, *args, **kwargs):
                        return self

                    def xlen(self, *args):
                        return self

                    async def execute(self):
                        await outer.release.wait()
                        return [[None, None], [], 0]

                return P(self)

        async def main():
            client = Hanging()
            svc = AsyncBloomFilterService(client, 1000, 0.01, use_mmap=True, mmap_dir=str(tmp_path), sync_interval=0)
            svc._init_mmap("f")
            task = asyncio.create_task(svc.exists("f", "x"))
            for _ in range(50):
                await asyncio.sleep(0)
                if svc._async_lock.locked():
                    break
            assert svc._async_lock.locked()  # the sync holds the lock while waiting for Redis
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert not svc._async_lock.locked()

            client.release.set()  # Redis answers again: no snapshot, so lookups go to Redis
            assert await svc.exists("f", "x") is False
            await svc.close()

        run(main())

    def test_unknown_on_error_rejected(self):
        with pytest.raises(ValueError, match="on_error"):
            AsyncBloomFilterService(AsyncFakeBloomRedis(), on_error="nope", replicate=False)


# --------------------------------------------------------------------------- live

REDIS_URL = os.environ.get("BLOOMSIEVE_REDIS_URL")
live = pytest.mark.skipif(not REDIS_URL, reason="BLOOMSIEVE_REDIS_URL not set")


def _unique(label):
    return f"bloomsieve:async-{label}:{uuid.uuid4().hex[:10]}"


@pytest.fixture
def live_env(tmp_path):
    """Yields helpers to make sync and async hosts sharing one Redis; cleans up after."""
    import redis

    sync_client = redis.from_url(REDIS_URL, socket_timeout=5)
    names = []

    def name(label):
        key = _unique(label)
        names.append(key)
        return key

    def sync_host(label, **kwargs):
        kwargs.setdefault("sync_interval", 0)
        return BloomFilterService(
            sync_client, 1000, 0.01, use_mmap=kwargs.pop("use_mmap", True), mmap_dir=str(tmp_path / label), **kwargs
        )

    def async_host(client, label, **kwargs):
        kwargs.setdefault("sync_interval", 0)
        return AsyncBloomFilterService(
            client, 1000, 0.01, use_mmap=kwargs.pop("use_mmap", True), mmap_dir=str(tmp_path / label), **kwargs
        )

    yield SimpleNamespace(name=name, sync=sync_host, async_=async_host)
    probe = BloomFilterService(sync_client)
    for key in names:
        probe.delete_filter(key)


def async_client():
    import redis.asyncio

    return redis.asyncio.from_url(REDIS_URL, socket_timeout=5)


@live
def test_live_async_basic_api(live_env):
    key, temp, lock = live_env.name("basic"), live_env.name("temp"), live_env.name("lock")

    async def main():
        client = async_client()
        try:
            async with live_env.async_(client, "a") as svc:
                assert await svc.create_filter(key)
                assert await svc.add(key, "alice")
                assert await svc.add_many(key, [f"u{i}" for i in range(50)])
                assert await svc.exists(key, "alice") is True
                assert await svc.exists(key, "nobody") is False
                assert await svc.exists_many(key, ["u1", "nobody", "u49"]) == [True, False, True]
                info = await svc.get_info(key)
                assert info["inserted"] == 51
                assert 0 < await svc.load_ratio(key) < 1
                assert await svc.acquire_lock(lock, ttl=10)
                assert await svc.acquire_lock(lock, ttl=10) is False
                assert await svc.release_lock(lock)
                assert await svc.rebuild(temp, ["fresh"])
                assert await svc.swap(temp, key)
                assert await svc.exists(key, "fresh") is True
                assert await svc.exists(key, "alice") is False
        finally:
            await client.aclose()

    run(main())


@live
def test_live_async_and_sync_hosts_replicate_both_ways(live_env):
    key = live_env.name("mixed")
    sync_host = live_env.sync("sync-host")

    async def main():
        client = async_client()
        try:
            async with live_env.async_(client, "async-host") as async_host:
                assert await async_host.create_filter(key)
                assert sync_host.create_filter(key)
                assert sync_host.exists(key, "from-async") is False

                assert await async_host.add_many(key, [f"from-async-{i}" for i in range(300)])
                assert all(sync_host.exists_many(key, [f"from-async-{i}" for i in range(300)]))

                assert sync_host.add(key, "from-sync")
                assert await async_host.exists(key, "from-sync") is True
                assert await async_host.exists(key, "nobody") is False
        finally:
            await client.aclose()
            sync_host.close()

    run(main())


@live
def test_live_async_late_joiner_bootstraps_from_compacted_snapshot(live_env):
    key = live_env.name("late")
    writer = live_env.sync("writer", max_log_entries=20)
    writer.create_filter(key)
    for i in range(30):
        writer.add(key, f"user:{i}")
    assert writer.exists(key, "nobody") is False  # compacts the log

    async def main():
        client = async_client()
        try:
            async with live_env.async_(client, "late") as late:
                assert all(await late.exists_many(key, [f"user:{i}" for i in range(30)]))
                assert await late.exists(key, "nobody") is False
        finally:
            await client.aclose()
            writer.close()

    run(main())


@live
def test_live_async_concurrent_tasks_share_one_service(live_env):
    key = live_env.name("concurrent")

    async def main():
        client = async_client()
        try:
            async with live_env.async_(client, "a") as svc:
                await svc.create_filter(key)

                async def worker(w):
                    for i in range(20):
                        await svc.add(key, f"{w}:{i}")
                        assert await svc.exists(key, f"{w}:{i}") is True

                await asyncio.gather(*(worker(w) for w in range(10)))
                assert all(await svc.exists_many(key, [f"{w}:{i}" for w in range(10) for i in range(20)]))
        finally:
            await client.aclose()

    run(main())
