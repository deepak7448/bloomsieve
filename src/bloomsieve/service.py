"""The synchronous Redis-backed service with a local mmap pre-filter.

:class:`BloomFilterService` combines RedisBloom with an optional local
memory-mapped Bloom filter.  The local filter acts as a cheap pre-filter: a
definite-negative answer short-circuits a Redis round-trip, while a possible
positive falls back to RedisBloom for verification.

With ``replicate=True`` (the default) every write is also recorded in a
per-filter change log in Redis, and each host's local mirror catches up on that
log before it answers a negative.  That keeps mirrors on *different machines*
correct; see :class:`BloomFilterService` for the exact guarantee.

The service logic lives in :mod:`bloomsieve._engine` and is shared with
:class:`bloomsieve.AsyncBloomFilterService`; this module only performs its Redis
operations with a synchronous client.
"""

from __future__ import annotations

from collections.abc import Iterable
from types import TracebackType
from typing import Any

from ._engine import ServiceBase
from ._ops import LOCK, UNLOCK, Cmd, Logic, Op, Pipe, Script, T


class BloomFilterService(ServiceBase):
    """A generic, reusable Redis Bloom filter service.

    Uses the native RedisBloom module commands (``BF.RESERVE``, ``BF.MADD``,
    ``BF.EXISTS``, ``BF.MEXISTS``) and an optional memory-mapped (``mmap``) local
    pre-filter.

    Arguments:
        redis_client: A ``redis.Redis`` (or compatible) client.  With
            ``replicate=True`` it must return bytes (``decode_responses=False``,
            the redis-py default).
        capacity, error_rate, expansion: Defaults for ``BF.RESERVE`` and for the
            size of local mirrors.
        use_mmap: Enable the local pre-filter on this host.
        mmap_dir: Directory holding local mirror files (default ``./bloom_filters``).
        on_error: What a public method does when Redis fails (a ``redis.RedisError``
            or ``OSError``).  ``"assume_present"`` (default): lookups answer
            ``True`` (safe for de-duplication: a failed check never lets a
            duplicate through) and other methods return ``False``; the failure is
            logged.  ``"assume_absent"``: the same, except that lookups answer
            ``False`` (for uses that must fail open).  ``"raise"``: the error
            propagates to the caller, nothing is logged.  Expected replies are not
            failures in any mode: ``create_filter`` on an existing filter returns
            ``True``, ``get_info`` on a missing filter reports ``ratio`` 1.0, and
            ``swap`` from a missing temporary filter returns ``False``.  Other
            exceptions (bugs, a bad item type) always propagate.
        file_mode: Permissions for new mirror and state files (default ``0o600``,
            owner only; the umask still applies).  Anyone who can write a mirror can
            make lookups skip Redis with a wrong answer, so keep it private unless
            all users sharing ``mmap_dir`` are trusted.
        replicate: Record every write in a per-filter change log in Redis so that
            local mirrors on *other* hosts learn about it (default ``True``).  Turn
            it off only if all writers of a filter share one mirror directory, or
            no host uses ``use_mmap``.
        sync_interval: Upper bound, in seconds, on how stale a local negative can
            be.  A mirror catches up with Redis before answering a negative if its
            last catch-up is older than this.  ``0`` means every lookup checks
            Redis first (always exact, but no faster than plain Redis).
        max_log_entries: Safety cap on the change log.  Mirrors compact the log
            automatically; if it still reaches this length (no mirror is running),
            replication of that filter stops and mirrors fall back to Redis until
            the filter is rebuilt.

    Consistency guarantee (``use_mmap=True``):
        ``exists`` returns ``False`` without asking Redis only when the local mirror
        has caught up with the filter's change log within the last
        ``sync_interval`` seconds.  So a local "absent" can only be wrong for an
        item added on *another* host less than ``sync_interval`` seconds ago.
        Writes made through the same mirror file are visible at once.  If the
        mirror cannot catch up (Redis unreachable, log missing or replication
        disabled), it stops answering negatives and every lookup goes to Redis.

        With ``replicate=False`` the mirror only sees writes made through services
        that share its file, so every writer must use the same ``mmap_dir`` (one
        host or a shared volume).

        The change log only contains writes made through ``BloomFilterService``
        (any host, with or without mmap).  Items added to the Redis filter by other
        means are invisible to mirrors.

    Redis requirements:
        Bloom commands (Redis 8, Redis Stack or RedisBloom) and Redis >= 6.2 for
        replication.  In Redis Cluster the filter, its change log and its snapshot
        share a hash slot automatically, unless the name contains ``}`` without a
        matching ``{``.

    Locking:
        ``acquire_lock``/``release_lock`` provide advisory TTL-based coordination for
        rebuild/rotation operations.  A lock is released only by the service that
        acquired it (ownership token), but there is no fencing: a lock can expire
        while its holder is still working.
    """

    def _run(self, logic: Logic[T]) -> T:
        """Run a piece of service logic, performing each Redis operation it yields."""
        value: Any = None
        error: BaseException | None = None
        while True:
            try:
                op = logic.send(value) if error is None else logic.throw(error)
            except StopIteration as stop:
                return stop.value
            value, error = None, None
            try:
                value = self._perform(op)
            except BaseException as exc:  # handed to the logic, which decides
                error = exc

    def _perform(self, op: Op) -> Any:
        if op is LOCK:
            self._lock.acquire()
            return None
        if op is UNLOCK:
            self._lock.release()
            return None
        if isinstance(op, Cmd):
            return getattr(self.redis, op.method)(*op.args, **op.kwargs)
        if isinstance(op, Script):
            return self._scripts[op.name](keys=op.keys, args=op.args)
        if isinstance(op, Pipe):
            pipe = self.redis.pipeline(transaction=op.transaction)
            for call in op.calls:
                if isinstance(call, Script):
                    self._scripts[call.name](keys=call.keys, args=call.args, client=pipe)
                else:
                    getattr(pipe, call.method)(*call.args, **call.kwargs)
            return pipe.execute()
        raise TypeError(f"unknown operation {op!r}")  # pragma: no cover

    def __enter__(self) -> BloomFilterService:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def create_filter(self, name: str, capacity: int | None = None, error_rate: float | None = None) -> bool:
        """Reserve a new Bloom filter in Redis using ``BF.RESERVE``.

        Returns ``True`` if the filter was created or already existed, ``False`` on
        an unrecoverable error.  A brand-new filter is put under replication (with
        ``replicate=True``) and its local mirror is trusted straight away, because
        an empty filter cannot hold anything the mirror lacks.  An existing
        filter is left as it is.
        """
        return self._run(self._create_filter(name, capacity, error_rate))

    # Backwards-compatible alias for the previous camelCase public name.
    createFilter = create_filter

    def add(self, name: str, item: str | bytes) -> bool:
        """Add an item to the filter (local mirror first, then Redis).

        Returns ``True`` when Redis accepted the write, ``False`` when it failed
        (or raises, with ``on_error="raise"``).
        """
        return self._run(self._add(name, item))

    def add_many(self, name: str, items: Iterable[str | bytes]) -> bool:
        """Add many items, sending all chunks to Redis in one round trip.

        Returns ``True`` when Redis accepted every chunk, ``False`` when it failed
        (or raises, with ``on_error="raise"``).
        """
        return self._run(self._add_many(name, items))

    def exists(self, name: str, item: str | bytes) -> bool:
        """Check whether an item is present.

        With a usable local mirror, a definite-negative local answer returns
        ``False`` without a Redis request.  Everything else (possible positive,
        mirror not caught up, or mmap disabled) verifies against RedisBloom.  If
        that fails, the answer depends on ``on_error`` (default: ``True``).
        """
        return self._run(self._exists(name, item))

    def exists_many(self, name: str, items: Iterable[str | bytes]) -> list[bool]:
        """Check many items; one result per item, in order.

        Local definite negatives are answered without Redis; all remaining items are
        verified with ``BF.MEXISTS`` in a single round trip.  On a Redis failure the
        unverified items get the ``on_error`` answer (default: ``True``).
        """
        return self._run(self._exists_many(name, items))

    def rebuild(
        self,
        name: str,
        items: Iterable[str | bytes] | None,
        capacity: int | None = None,
        error_rate: float | None = None,
    ) -> bool:
        """Re-create a filter with a fresh set of items.

        The existing Redis filter (and its change log) is deleted, the local mirror
        is discarded, a new filter is reserved and populated in chunks (local
        mirror first, then Redis).  ``None`` items are skipped.  With
        ``replicate=True`` the result is published as a snapshot that mirrors on
        other hosts download on their next sync.

        Rebuilding a filter in place leaves it empty while it is being refilled; to
        keep serving reads, rebuild under a temporary name and :meth:`swap` it in.

        On any Redis error during population the method returns ``False`` after
        logging the failure (or raises, with ``on_error="raise"``); the partially
        populated filter is left in place.
        """
        return self._run(self._rebuild(name, items, capacity, error_rate))

    def delete_filter(self, name: str) -> bool:
        """Delete a filter everywhere: in Redis (with its change log and snapshot) and its local mirror.

        Returns ``False`` if the Redis delete failed (the local mirror is removed anyway).
        """
        return self._run(self._delete_filter(name))

    def get_info(self, name: str) -> dict[str, Any]:
        """Return ``{"capacity": int, "inserted": int, "ratio": float}`` for a filter.

        A missing filter reports ``ratio`` 1.0 (so "rebuild when ratio is high"
        logic recreates it); any other Redis error reports 0.0 (or raises, with
        ``on_error="raise"``).
        """
        return self._run(self._get_info(name))

    def acquire_lock(self, lock_name: str, ttl: int = 600) -> bool:
        """Advisorily acquire a Redis lock (``SET NX EX`` with a random token)."""
        return self._run(self._acquire_lock(lock_name, ttl))

    def release_lock(self, lock_name: str) -> bool:
        """Release a lock previously acquired by *this* service.

        Returns ``False`` if this service does not hold the lock, or if it expired
        and was taken by someone else in the meantime (their lock is left alone).
        """
        return self._run(self._release_lock(lock_name))

    def swap(self, temp_name: str, live_name: str) -> bool:
        """Point the live filter at a rebuilt temporary filter.

        Order of operations and recovery model:

        1. In Redis, rename ``temp_name`` to ``live_name``; with replication its
           change log and snapshot move with it in the same transaction.  If this
           fails, nothing is changed and ``False`` is returned.
        2. With mmap enabled, trust in the live mirror is revoked, then the temporary
           mirror file (and its marker) is moved over the live one with
           ``os.replace``.  If there is no temporary mirror on this host, the stale
           live mirror is deleted instead.

        With replication, mirrors on every host (including one without a temporary
        mirror) notice the new generation on their next sync and load it from the
        snapshot.  Without replication, a host without the temporary mirror falls
        back to Redis until the filter is rebuilt there.  A failure in step 2 never
        leaves a stale mirror answering negatives; the method returns ``False``.
        """
        return self._run(self._swap(temp_name, live_name))

    def flush(self, name: str | None = None) -> None:
        """Persist local mmap mirrors to durable storage.

        With ``name`` set only that mirror is flushed; otherwise every cached
        mirror is flushed.  No-op when mmap is disabled.
        """
        return self._run(self._flush(name))

    def close(self, name: str | None = None) -> None:
        """Flush and close local mirrors (one, or all of them).

        The service stays usable; mirrors are reopened on the next call that needs
        them.  Files on disk are kept.
        """
        return self._run(self._close(name))

    def load_ratio(self, name: str) -> float:
        """Return the fill ratio (``inserted / capacity``, 0.0-1.0)."""
        return (self.get_info(name))["ratio"]

    def mark_synced(self, name: str) -> bool:
        """Declare that the local mirror of ``name`` holds every item in Redis.

        Only for ``replicate=False`` (with replication, mirrors sync themselves;
        use :meth:`rebuild` to bring a filter under replication).  Only call this
        when you know it is true, for example after populating the mirror and
        Redis from the same source: marking an incomplete mirror as synced produces
        false negatives.  Returns ``False`` if it does not apply or failed.
        """
        return self._mark_synced(name)
