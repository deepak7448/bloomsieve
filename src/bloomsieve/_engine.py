"""The service logic, shared by the sync and the async service.

Every method that needs Redis is a generator (see :mod:`bloomsieve._ops`): it
yields the operations it wants performed and receives their results.  Local
mirror work happens inline through :class:`bloomsieve._mirror.MirrorStore`.
"""

from __future__ import annotations

import logging
import os
import threading
import time
import uuid
from collections.abc import Iterable
from typing import Any

from . import _ops
from ._mirror import TRUST_SUFFIX, Mirror, MirrorStore, remove_quietly
from ._ops import (
    CHUNK_SIZE,
    LOCK,
    ON_ERROR_VALUES,
    READ_BATCH,
    REDIS_ERRORS,
    SCRIPTS,
    UNLOCK,
    ZERO_ID,
    Logic,
    OnError,
    Pipe,
    Script,
    chunks,
    cmd,
    log_key,
    snapshot_key,
    stream_id,
    text,
)
from .core import DEFAULT_FILE_MODE, BloomFilter, _publish_file
from .utils import get_optimal_m_k

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows has no fcntl
    fcntl = None  # type: ignore[assignment]

logger = logging.getLogger("bloomsieve.redis_service")

_MARKER_EVERY = 10.0  # seconds between persisting the replication cursor


class ServiceBase:
    """Configuration and logic common to :class:`BloomFilterService` and :class:`AsyncBloomFilterService`."""

    def __init__(
        self,
        redis_client: Any,
        capacity: int = 1000000,
        error_rate: float = 0.001,
        expansion: int = 2,
        use_mmap: bool = False,
        mmap_dir: str | None = None,
        replicate: bool = True,
        sync_interval: float = 0.5,
        max_log_entries: int = 1_000_000,
        file_mode: int = DEFAULT_FILE_MODE,
        on_error: OnError = "assume_present",
    ):
        if on_error not in ON_ERROR_VALUES:
            raise ValueError(f"on_error must be one of {ON_ERROR_VALUES}, got {on_error!r}")
        self.redis = redis_client
        self.capacity = capacity
        self.error_rate = error_rate
        self.expansion = expansion
        self.use_mmap = use_mmap
        self.mmap_dir = mmap_dir or os.path.join(os.getcwd(), "bloom_filters")
        self.replicate = replicate
        self.sync_interval = sync_interval
        self.max_log_entries = max_log_entries
        self.file_mode = file_mode
        self.on_error = on_error

        if replicate:
            pool_kwargs = getattr(getattr(redis_client, "connection_pool", None), "connection_kwargs", {})
            if isinstance(pool_kwargs, dict) and pool_kwargs.get("decode_responses") is True:
                raise ValueError("replicate=True needs a Redis client with decode_responses=False")

        self._lock = threading.RLock()
        self._store = MirrorStore(self.mmap_dir, capacity, error_rate, replicate, sync_interval, file_mode, self._lock)
        self._cold_warned: set[str] = set()
        self._lock_tokens: dict[str, str] = {}
        self._scripts = (
            {name: redis_client.register_script(source) for name, source in SCRIPTS.items()} if replicate else {}
        )

    # ------------------------------------------------------------------ helpers

    @property
    def _mirrors(self) -> dict[str, Mirror]:
        return self._store.mirrors

    def _mmap_path(self, name: str) -> str:
        return self._store.path(name)

    def _snapshot_key(self, name: str) -> str:
        return snapshot_key(name)

    def _log_key(self, name: str) -> str:
        return log_key(name)

    def _entry(self, name: str, capacity: int | None = None, error_rate: float | None = None) -> Mirror | None:
        return self._store.entry(name, capacity, error_rate) if self.use_mmap else None

    def _init_mmap(
        self,
        name: str,
        capacity: int | None = None,
        error_rate: float | None = None,
    ) -> BloomFilter | None:
        """Return the local mmap filter for ``name``, creating it on demand.

        Returns ``None`` when mmap is disabled or the local filter could not be
        opened; callers then fall back to Redis.  Failures are logged.
        """
        entry = self._entry(name, capacity, error_rate)
        return entry.bf if entry is not None else None

    def _redis_failed(self, level: int, message: str, *args: Any) -> None:
        """Handle a Redis failure inside an ``except`` block: re-raise it or log it."""
        if self.on_error == "raise":
            raise  # always called from an except block
        logger.log(level, message, *args)

    @property
    def _lookup_fallback(self) -> bool:
        return self.on_error != "assume_absent"

    def _mark_synced(self, name: str) -> bool:
        if self.replicate:
            logger.warning("mark_synced has no effect with replicate=True; use rebuild() instead")
            return False
        if not self.use_mmap:
            return False
        return self._store.mark_synced(name)

    # ------------------------------------------------------------------ mirror freshness

    def _fresh_entry(self, name: str) -> Logic[Mirror | None]:
        """Return the mirror entry, catching it up with Redis first if a sync is due.

        Returns ``None`` when the mirror exists but could not be brought up to date.
        """
        entry = self._entry(name)
        if entry is None or not self.replicate:
            return entry
        now = time.monotonic()
        if now - entry.synced_at < self.sync_interval:
            return entry
        # A trusted mirror re-syncs whenever it is stale; a mirror that could not
        # sync (no snapshot, Redis down) retries once per interval and meanwhile
        # leaves every lookup to Redis.
        if not (entry.trusted or now - entry.sync_attempt_at >= self.sync_interval):
            return None
        if not (yield from self._sync(name)):
            return None
        return self._mirrors.get(name)

    def _usable_mirror(self, name: str) -> Logic[BloomFilter | None]:
        """Return the mirror if it may answer definite negatives right now, else ``None``."""
        if not self.use_mmap:
            return None
        entry = yield from self._fresh_entry(name)
        if entry is None:
            current = self._mirrors.get(name)
            if current is None or current.trusted or not self.replicate:
                return None
            entry = current  # fall through to the one-time "not trusted" warning
        if not entry.trusted:
            if name not in self._cold_warned:
                self._cold_warned.add(name)
                logger.warning(
                    "local mirror for %s is not known to hold every item in Redis; lookups fall back to Redis%s",
                    name,
                    " (no replication snapshot: rebuild the filter to enable it)"
                    if self.replicate
                    else " until it is rebuilt (rebuild/swap/mark_synced)",
                )
            return None
        return entry.bf

    def _sync_after_write(self, name: str) -> Logic[None]:
        # Hosts with a mirror also sync (and therefore compact the change log) on
        # the write path, so a write-heavy, lookup-light filter cannot fill the log.
        if self.use_mmap and self.replicate:
            try:
                yield from self._fresh_entry(name)
            except Exception as exc:  # pragma: no cover - _sync already logs and absorbs errors
                logger.warning("failed to sync local mirror %s after a write: %s", name, exc)

    # ------------------------------------------------------------------ replication

    def _sync(self, name: str) -> Logic[bool]:
        """Catch the local mirror up with the filter's change log in Redis.

        Returns ``True`` when the mirror is now trusted and up to date.
        """
        yield LOCK
        try:
            entry = self._entry(name)
            if entry is None:
                return False
            started = time.monotonic()
            if entry.trusted and started - entry.synced_at < self.sync_interval:
                return True  # another caller synced while we waited for the lock
            entry.sync_attempt_at = started
            try:
                caught_up = yield from self._catch_up(name, entry)
            except Exception as exc:
                logger.warning("failed to sync local mirror %s with Redis (falling back to Redis): %s", name, exc)
                current = self._mirrors.get(name)
                if current is not None:
                    current.trusted = current.bf.synced = False
                    current.sync_attempt_at = started
                return False
            if caught_up is None:
                return False
            caught_up.sync_attempt_at = started
            if not caught_up.trusted:
                return False
            caught_up.synced_at = started
            if started - caught_up.marker_written_at >= _MARKER_EVERY:
                self._store.write_marker(name, caught_up)
            return True
        finally:
            yield UNLOCK

    def _catch_up(self, name: str, entry: Mirror) -> Logic[Mirror | None]:
        snap_key, log = snapshot_key(name), log_key(name)
        while True:
            (generation, snap_cursor), streams, log_len = yield Pipe(
                True,
                [
                    cmd("hmget", snap_key, "gen", "cursor"),
                    cmd("xread", {log: entry.cursor}, count=READ_BATCH),
                    cmd("xlen", log),
                ],
            )

            if generation is None:
                # No snapshot: the filter is not replicated (never created through a
                # replicating service, or replication was dropped).
                entry.trusted = entry.bf.synced = False
                entry.generation = None
                return entry

            generation = text(generation)
            if generation != entry.generation or stream_id(snap_cursor) > stream_id(entry.cursor):
                # New generation (rebuild/swap elsewhere), or the log was compacted
                # past our position: start over from the snapshot.
                replaced = yield from self._bootstrap(name, entry)
                if replaced is None:
                    return None
                entry = replaced
                continue

            entries = []
            for _, stream_entries in streams.items() if isinstance(streams, dict) else streams or ():
                entries.extend(stream_entries)
            if entries:
                items = [field for _, fields in entries for field in fields]
                entry.bf.add_many(items)
                entry.cursor = text(entries[-1][0])
            if len(entries) < READ_BATCH:
                break

        entry.trusted = entry.bf.synced = True
        threshold = min(max(10_000, entry.bf.byte_size // 64), max(1, self.max_log_entries // 2))
        if log_len >= threshold:
            yield from self._compact(name, entry)
        return entry

    def _bootstrap(self, name: str, entry: Mirror) -> Logic[Mirror | None]:
        """Make the local mirror equal to the filter's current Redis snapshot."""
        generation, m, k, cursor, data = yield cmd("hmget", snapshot_key(name), "gen", "m", "k", "cursor", "data")
        if generation is None:
            entry.generation = None
            return entry
        generation, m, k, cursor = text(generation), int(m), int(k), text(cursor)
        data = data or b""
        return self._load_snapshot(name, generation, m, k, cursor, data)

    def _load_snapshot(self, name: str, generation: str, m: int, k: int, cursor: str, data: bytes) -> Mirror | None:
        store = self._store
        path = store.path(name)
        lock_fd = os.open(path + ".lock", os.O_RDWR | os.O_CREAT | os.O_APPEND, self.file_mode)
        lock_fh = os.fdopen(lock_fd, "a+b")
        try:
            if fcntl is not None:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)  # one bootstrap per host at a time

            with store.lock:
                # Another process on this host may have bootstrapped the file already.
                store.close(name)
                fresh = store.open(name)
                if fresh is None:
                    return None
                if fresh.generation == generation and (fresh.bf.m, fresh.bf.k) == (m, k):
                    if data and stream_id(cursor) > stream_id(fresh.cursor):
                        fresh.bf.merge_bytes(data)  # fill the gap the compaction trimmed
                        fresh.cursor = cursor
                    return fresh

                if generation != fresh.generation or (fresh.bf.m, fresh.bf.k) != (m, k):
                    logger.info("loading local mirror %s from the Redis snapshot (generation %s)", name, generation)
                    remove_quietly(path + TRUST_SUFFIX)
                    store.mirrors.pop(name, None)
                    fresh.bf.close()
                    _publish_file(path, m, k, replace=True, mode=self.file_mode)
                    fresh = store.open(name)
                    if fresh is None:
                        return None
                if data:
                    fresh.bf.merge_bytes(data)
                fresh.generation, fresh.cursor = generation, cursor
                store.write_marker(name, fresh)
                return fresh
        finally:
            lock_fh.close()

    def _compact(self, name: str, entry: Mirror) -> Logic[None]:
        """Publish this up-to-date mirror as the new snapshot and trim the log."""
        try:
            done = yield Script(
                "compact",
                [snapshot_key(name), log_key(name)],
                [entry.generation, entry.cursor, entry.bf.to_bytes()],
            )
        except Exception as exc:
            logger.warning("failed to compact the change log of %s: %s", name, exc)
            return
        if done:
            logger.info("compacted the change log of %s at %s", name, entry.cursor)

    def _write_items(self, name: str, items: list[str | bytes]) -> Logic[Any]:
        """Write items to Redis (change log + filter); returns the log entry id or None."""
        if not self.replicate:
            yield cmd("execute_command", "BF.MADD", name, *items)
            return None
        entry_id, dropped = yield self._write_script_call(name, items)
        if dropped:
            self._log_dropped(name)
        return entry_id or None

    def _write_script_call(self, name: str, items: list[str | bytes]) -> Script:
        return Script("write", [name, snapshot_key(name), log_key(name)], [self.max_log_entries, *items])

    def _log_dropped(self, name: str) -> None:
        logger.error(
            "change log of %s reached %d entries without being compacted; replication is disabled "
            "for it and local mirrors fall back to Redis until it is rebuilt",
            name,
            self.max_log_entries,
        )

    def _create_snapshot(self, name: str, capacity: int, error_rate: float) -> Logic[bool]:
        m, k = get_optimal_m_k(capacity, error_rate)
        try:
            return bool((yield Script("create_snapshot", [snapshot_key(name)], [uuid.uuid4().hex, m, k])))
        except Exception as exc:
            logger.warning("failed to create the replication snapshot of %s: %s", name, exc)
            return False

    # ------------------------------------------------------------------ housekeeping

    def _flush(self, name: str | None) -> Logic[None]:
        yield LOCK
        try:
            self._store.flush(name)
        finally:
            yield UNLOCK

    def _close(self, name: str | None) -> Logic[None]:
        yield LOCK
        try:
            self._store.close_all(name)
        finally:
            yield UNLOCK

    # ------------------------------------------------------------------ public operations

    def _create_filter(self, name: str, capacity: int | None, error_rate: float | None) -> Logic[bool]:
        cap = capacity if capacity is not None else self.capacity
        err = error_rate if error_rate is not None else self.error_rate

        try:
            yield cmd("execute_command", "BF.RESERVE", name, str(err), str(cap), "EXPANSION", str(self.expansion))
        except REDIS_ERRORS as exc:
            message = str(exc)
            if "item exists" in message or "already exists" in message:
                if self.use_mmap:
                    self._init_mmap(name, cap, err)
                return True
            self._redis_failed(logging.WARNING, "BF.RESERVE failed for %s: %s", name, message)
            return False

        if self.replicate:
            yield from self._create_snapshot(name, cap, err)
        if self.use_mmap:
            entry = self._entry(name, cap, err)
            if entry is not None and not self.replicate:
                with self._lock:
                    if self._store.write_marker(name, entry):
                        entry.trusted = entry.bf.synced = True
        return True

    def _add(self, name: str, item: str | bytes) -> Logic[bool]:
        if self.use_mmap:
            self._store.add_many(name, [item])
        try:
            if self.replicate:
                yield from self._write_items(name, [item])
            else:
                yield cmd("execute_command", "BF.ADD", name, item)
        except REDIS_ERRORS as exc:
            self._redis_failed(logging.WARNING, "BF.ADD failed for %s: %s", name, exc)
            return False
        yield from self._sync_after_write(name)
        return True

    def _add_many(self, name: str, items: Iterable[str | bytes]) -> Logic[bool]:
        items = list(items)
        if not items:
            return True
        if self.use_mmap:
            self._store.add_many(name, items)
        try:
            calls = [
                self._write_script_call(name, chunk)
                if self.replicate
                else cmd("execute_command", "BF.MADD", name, *chunk)
                for chunk in chunks(items, CHUNK_SIZE)
            ]
            for result in (yield Pipe(False, calls)):
                if self.replicate and result and result[1]:
                    logger.error("change log of %s overflowed; replication is disabled until rebuild", name)
        except REDIS_ERRORS as exc:
            self._redis_failed(logging.WARNING, "BF.MADD failed for %s: %s", name, exc)
            return False
        yield from self._sync_after_write(name)
        return True

    def _exists(self, name: str, item: str | bytes) -> Logic[bool]:
        if self.use_mmap:
            bf = yield from self._usable_mirror(name)
            if bf is not None:
                try:
                    if item not in bf:
                        return False
                except Exception as exc:
                    logger.warning("failed to read local mmap filter %s: %s", name, exc)
        try:
            return bool((yield cmd("execute_command", "BF.EXISTS", name, item)))
        except REDIS_ERRORS as exc:
            fallback = self._lookup_fallback
            self._redis_failed(logging.WARNING, "BF.EXISTS failed for %s (answering %s): %s", name, fallback, exc)
            return fallback

    def _exists_many(self, name: str, items: Iterable[str | bytes]) -> Logic[list[bool]]:
        items = list(items)
        results = [True] * len(items)
        pending = list(range(len(items)))

        bf = (yield from self._usable_mirror(name)) if self.use_mmap else None
        if bf is not None:
            try:
                maybe = [item in bf for item in items]
            except Exception as exc:
                logger.warning("failed to read local mmap filter %s: %s", name, exc)
            else:
                pending = [i for i, hit in enumerate(maybe) if hit]
                results = maybe  # local False is final; local True is re-checked below

        if not pending:
            return results
        try:
            index_chunks = list(chunks(pending, CHUNK_SIZE))
            calls = [cmd("execute_command", "BF.MEXISTS", name, *(items[i] for i in chunk)) for chunk in index_chunks]
            for chunk, answers in zip(index_chunks, (yield Pipe(False, calls)), strict=True):
                for i, answer in zip(chunk, answers, strict=True):
                    results[i] = bool(answer)
        except REDIS_ERRORS as exc:
            fallback = self._lookup_fallback
            self._redis_failed(logging.WARNING, "BF.MEXISTS failed for %s (answering %s): %s", name, fallback, exc)
            for i in pending:
                results[i] = fallback
        return results

    def _rebuild(
        self,
        name: str,
        items: Iterable[str | bytes] | None,
        capacity: int | None,
        error_rate: float | None,
    ) -> Logic[bool]:
        try:
            if self.replicate:
                yield cmd("delete", name, snapshot_key(name), log_key(name))
            else:
                yield cmd("delete", name)
        except REDIS_ERRORS as exc:
            self._redis_failed(logging.WARNING, "failed to delete Redis filter %s during rebuild: %s", name, exc)

        if self.use_mmap:
            yield from self._discard_local(name)

        if not (yield from self._create_filter(name, capacity, error_rate)):
            logger.error("rebuild of %s failed: could not reserve the Redis filter", name)
            return False

        entry = self._entry(name, capacity, error_rate) if self.use_mmap else None
        written = 0
        last_id = None
        for chunk in chunks((item for item in items or () if item is not None), CHUNK_SIZE):
            if self.use_mmap:
                self._store.add_many(name, chunk)
            try:
                last_id = (yield from self._write_items(name, chunk)) or last_id
                written += 1
            except REDIS_ERRORS as exc:
                self._redis_failed(logging.ERROR, "rebuild of %s failed while inserting a chunk: %s", name, exc)
                return False

        if entry is not None and self.replicate:
            yield from self._adopt_rebuild(name, written, last_id)
        elif self.use_mmap:
            yield from self._flush(name)
        return True

    def _discard_local(self, name: str) -> Logic[None]:
        yield LOCK
        try:
            self._store.discard(name)
        finally:
            yield UNLOCK

    def _adopt_rebuild(self, name: str, written: int, last_id: Any) -> Logic[None]:
        """After a rebuild, skip replaying our own log entries and publish a snapshot."""
        yield LOCK
        try:
            entry = self._entry(name)
            if entry is None:
                return
            try:
                generation, snap_cursor = yield cmd("hmget", snapshot_key(name), "gen", "cursor")
                log_len = yield cmd("xlen", log_key(name))
            except Exception as exc:
                logger.warning("could not finish publishing rebuild of %s: %s", name, exc)
                return
            if generation is None:
                return
            entry.generation = text(generation)
            # Only this rebuild wrote to the fresh log: the mirror already holds every
            # entry, so it can start after the last one instead of replaying them.
            if last_id is not None and log_len == written and text(snap_cursor) == ZERO_ID:
                entry.cursor = text(last_id)
                entry.trusted = entry.bf.synced = True
                entry.synced_at = time.monotonic()
                yield from self._compact(name, entry)
                self._store.write_marker(name, entry)
            else:
                entry.synced_at = float("-inf")  # replay on the next lookup
        finally:
            yield UNLOCK

    def _delete_filter(self, name: str) -> Logic[bool]:
        if self.use_mmap:
            yield from self._discard_local(name)
        try:
            yield cmd("delete", name, snapshot_key(name), log_key(name))
            return True
        except REDIS_ERRORS as exc:
            self._redis_failed(logging.WARNING, "failed to delete Redis filter %s: %s", name, exc)
            return False

    def _get_info(self, name: str) -> Logic[dict[str, Any]]:
        try:
            info = yield cmd("execute_command", "BF.INFO", name)
        except REDIS_ERRORS as exc:
            message = str(exc)
            if "not found" in message or "no such key" in message:
                return {"capacity": 0, "inserted": 0, "ratio": 1.0}
            self._redis_failed(logging.WARNING, "BF.INFO failed for %s: %s", name, message)
            return {"capacity": 0, "inserted": 0, "ratio": 0.0}

        info_dict: dict[str, Any] = {}
        if isinstance(info, dict):
            info_dict = {k.decode("utf-8") if isinstance(k, bytes) else k: v for k, v in info.items()}
        elif isinstance(info, list):
            for i in range(0, len(info), 2):
                k = info[i]
                k_str = k.decode("utf-8") if isinstance(k, bytes) else str(k)
                info_dict[k_str] = info[i + 1]

        inserted = info_dict.get("Number of items inserted") or info_dict.get("number of items inserted") or 0
        capacity = (
            info_dict.get("max_elements")
            or info_dict.get("maxElements")
            or info_dict.get("Capacity")
            or info_dict.get("capacity")
            or 1
        )
        return {
            "capacity": int(capacity),
            "inserted": int(inserted),
            "ratio": float(inserted) / float(capacity) if capacity else 0.0,
        }

    def _acquire_lock(self, lock_name: str, ttl: int) -> Logic[bool]:
        token = uuid.uuid4().hex
        try:
            acquired = bool((yield cmd("set", f"lock:{lock_name}", token, nx=True, ex=ttl)))
        except REDIS_ERRORS as exc:
            self._redis_failed(logging.WARNING, "failed to acquire lock %s: %s", lock_name, exc)
            return False
        if acquired:
            with self._lock:
                self._lock_tokens[lock_name] = token
        return acquired

    def _release_lock(self, lock_name: str) -> Logic[bool]:
        with self._lock:
            token = self._lock_tokens.pop(lock_name, None)
        if token is None:
            logger.warning("lock %s is not held by this service; not releasing it", lock_name)
            return False
        try:
            released = bool((yield cmd("eval", _ops.RELEASE_LOCK_SCRIPT, 1, f"lock:{lock_name}", token)))
        except REDIS_ERRORS as exc:
            self._redis_failed(logging.WARNING, "failed to release lock %s: %s", lock_name, exc)
            return False
        if not released:
            logger.warning("lock %s had expired or was taken over before release", lock_name)
        return released

    def _swap(self, temp_name: str, live_name: str) -> Logic[bool]:
        try:
            if self.replicate:
                temp_snap, temp_log = snapshot_key(temp_name), log_key(temp_name)
                live_snap, live_log = snapshot_key(live_name), log_key(live_name)
                has_filter, has_snap, has_log = yield Pipe(
                    False, [cmd("exists", temp_name), cmd("exists", temp_snap), cmd("exists", temp_log)]
                )
                if not has_filter:
                    logger.error("cannot swap %s -> %s: %s does not exist", temp_name, live_name, temp_name)
                    return False
                calls = [cmd("rename", temp_name, live_name)]
                calls.append(cmd("rename", temp_snap, live_snap) if has_snap else cmd("delete", live_snap))
                calls.append(cmd("rename", temp_log, live_log) if has_snap and has_log else cmd("delete", live_log))
                yield Pipe(True, calls)
            else:
                yield cmd("rename", temp_name, live_name)
        except REDIS_ERRORS as exc:
            if "no such key" in str(exc):
                logger.error("cannot swap %s -> %s: %s does not exist", temp_name, live_name, temp_name)
                return False
            self._redis_failed(logging.ERROR, "Redis rename %s -> %s failed: %s", temp_name, live_name, exc)
            return False

        if not self.use_mmap:
            return True
        yield LOCK
        try:
            return self._store.swap(temp_name, live_name)
        finally:
            yield UNLOCK
