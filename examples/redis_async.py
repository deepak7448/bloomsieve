"""Async pre-filter: the Redis pre-filter in an asyncio application.

Covers: ``AsyncBloomFilterService`` on a ``redis.asyncio`` client, concurrent
lookups from many tasks, and ``on_error="raise"`` for callers that must know
when Redis failed.

Run (needs Redis with the Bloom module, e.g. Redis 8 or redis-stack):
    pip install "bloomsieve[redis]"
    python examples/redis_async.py
"""

import asyncio
import os
import tempfile
import time

from bloomsieve import AsyncBloomFilterService

REDIS_URL = os.environ.get("BLOOMSIEVE_REDIS_URL", "redis://localhost:6379/0")


async def connect():
    try:
        import redis.asyncio as redis
    except ImportError:
        print('Skipping: install the extra with  pip install "bloomsieve[redis]"')
        return None
    client = redis.from_url(REDIS_URL, socket_timeout=2)
    try:
        await client.ping()
    except redis.RedisError:
        print(f"Skipping: no Redis server reachable at {REDIS_URL}")
        await client.aclose()
        return None
    return client


async def main() -> None:
    client = await connect()
    if client is None:
        return

    name = "example:async_sessions"
    try:
        async with AsyncBloomFilterService(
            redis_client=client,
            capacity=100_000,
            error_rate=0.001,
            use_mmap=True,
            mmap_dir=tempfile.mkdtemp(prefix="bloomsieve-async-"),
            on_error="raise",  # a Redis failure raises instead of returning True/False
        ) as svc:
            await svc.rebuild(name, [f"session:{i}" for i in range(10_000)])

            # Many request handlers checking at once.  Unknown sessions are answered
            # by the local mirror; known ones are confirmed by Redis without
            # blocking the event loop.  The semaphore stands in for a web server's
            # concurrency limit and keeps within the client's connection pool.
            limit = asyncio.Semaphore(50)

            async def handle(session: str) -> bool:
                async with limit:
                    return await svc.exists(name, session)

            queries = [f"session:{i}" for i in range(0, 20_000, 10)]
            started = time.perf_counter()
            answers = await asyncio.gather(*(handle(q) for q in queries))
            elapsed = time.perf_counter() - started
            print(f"{len(queries)} concurrent lookups in {elapsed * 1000:.0f} ms, {sum(answers)} present")

            print("session:42 present:", await svc.exists(name, "session:42"))
            print("session:-1 present:", await svc.exists(name, "session:-1"))
            await svc.delete_filter(name)
    finally:
        await client.delete(name, f"bloomsieve:{{{name}}}:snap", f"bloomsieve:{{{name}}}:log")
        await client.aclose()


if __name__ == "__main__":
    asyncio.run(main())
