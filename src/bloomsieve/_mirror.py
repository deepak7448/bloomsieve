"""Local mirror files: opening, caching, trust markers and file moves.

Nothing here talks to Redis.  :class:`MirrorStore` is shared by the sync and the
async service; all of its work is local file and ``mmap`` access.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import threading
import time
import uuid
from typing import Any

from ._ops import ZERO_ID
from .core import BloomFilter

logger = logging.getLogger("bloomsieve.redis_service")

_SAFE_FILENAME = re.compile(r"[^A-Za-z0-9_.-]")
TRUST_SUFFIX = ".synced"


class Mirror:
    """A cached local mirror and its trust / replication state (per process)."""

    __slots__ = (
        "bf",
        "identity",
        "file_id",
        "checked_at",
        "trusted",
        "generation",
        "cursor",
        "synced_at",
        "sync_attempt_at",
        "marker_written_at",
    )

    def __init__(self, bf: BloomFilter, identity: str, file_id: str) -> None:
        self.bf = bf
        # ``identity`` (device and inode) detects that the path now points at a
        # different file; it is only compared while this process holds the old file
        # open, so the inode cannot have been reused.  ``file_id`` (random, stored in
        # the file) ties a trust marker to one specific file, even across restarts.
        self.identity = identity
        self.file_id = file_id
        self.checked_at = time.monotonic()
        self.trusted = False
        self.generation: str | None = None
        self.cursor = ZERO_ID
        self.synced_at = float("-inf")
        self.sync_attempt_at = float("-inf")
        self.marker_written_at = float("-inf")


def file_identity(st: os.stat_result) -> str:
    return f"{st.st_dev}:{st.st_ino}"


def remove_quietly(path: str) -> None:
    try:
        os.remove(path)
    except FileNotFoundError:
        pass
    except OSError as exc:
        logger.warning("failed to remove %s: %s", path, exc)


class MirrorStore:
    """The mirror files of one service: a cache of open mirrors and their markers.

    ``lock`` is a reentrant thread lock guarding the cache.  It is only ever held
    for local work, never across a Redis call.
    """

    def __init__(
        self,
        mmap_dir: str,
        capacity: int,
        error_rate: float,
        replicate: bool,
        sync_interval: float,
        file_mode: int,
        lock: threading.RLock,
    ) -> None:
        self.mmap_dir = mmap_dir
        self.capacity = capacity
        self.error_rate = error_rate
        self.replicate = replicate
        self.sync_interval = sync_interval
        self.file_mode = file_mode
        self.lock = lock
        self.mirrors: dict[str, Mirror] = {}

    # ------------------------------------------------------------------ naming

    def mmap_name(self, name: str) -> str:
        """Return a filesystem-safe filename for a filter name.

        Names made only of ``[A-Za-z0-9_.-]`` are used as-is.  Other names are
        sanitised and suffixed with a short hash of the original name so that two
        different names (``a/b`` and ``a_b``) never share a file.
        """
        safe = _SAFE_FILENAME.sub("_", name)
        if safe != name:
            safe = f"{safe}-{hashlib.sha1(name.encode('utf-8')).hexdigest()[:8]}"
        return safe

    def path(self, name: str) -> str:
        return os.path.join(self.mmap_dir, f"{self.mmap_name(name)}.bloom")

    # ------------------------------------------------------------------ trust markers

    def read_marker(self, name: str, file_id: str) -> dict[str, Any] | None:
        """Return the marker for ``name`` if it belongs to the file with ``file_id``."""
        try:
            with open(self.path(name) + TRUST_SUFFIX, encoding="utf-8") as fh:
                marker = json.load(fh)
        except (OSError, ValueError):
            return None
        if not isinstance(marker, dict) or marker.get("file_id") != file_id:
            return None
        return marker

    def write_marker(self, name: str, entry: Mirror) -> bool:
        """Persist the mirror's state; flushes the mirror first so the marker never runs ahead."""
        marker_path = self.path(name) + TRUST_SUFFIX
        marker: dict[str, Any] = {"file_id": entry.file_id}
        if self.replicate:
            if entry.generation is None:
                return False
            marker.update(generation=entry.generation, cursor=entry.cursor)
        try:
            entry.bf.flush()
            tmp = f"{marker_path}.{os.getpid()}.{uuid.uuid4().hex[:12]}.tmp"
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, self.file_mode)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(marker, fh)
            os.replace(tmp, marker_path)
        except (OSError, RuntimeError, ValueError) as exc:
            logger.warning("failed to persist local mirror state for %s: %s", name, exc)
            return False
        entry.marker_written_at = time.monotonic()
        return True

    # ------------------------------------------------------------------ mirror cache

    def open(self, name: str, capacity: int | None = None, error_rate: float | None = None) -> Mirror | None:
        filepath = self.path(name)
        cap = capacity if capacity is not None else self.capacity
        err = error_rate if error_rate is not None else self.error_rate
        try:
            bf = BloomFilter(capacity=cap, error_rate=err, filepath=filepath, mode=self.file_mode)
            identity = file_identity(os.fstat(bf._file.fileno()))  # type: ignore[union-attr]
            file_id = bf._ensure_file_id()
        except Exception as exc:
            logger.warning("failed to open local mmap filter %s at %s: %s", name, filepath, exc)
            return None

        entry = Mirror(bf, identity, file_id)
        marker = self.read_marker(name, file_id)
        if self.replicate:
            if marker is not None and isinstance(marker.get("generation"), str):
                entry.generation = marker["generation"]
                entry.cursor = str(marker.get("cursor") or ZERO_ID)
        else:
            entry.trusted = marker is not None
        bf.synced = entry.trusted
        with self.lock:
            self.mirrors[name] = entry
        if bf.newly_created:
            logger.info("created local Bloom filter file %s (name=%s)", filepath, name)
        return entry

    def entry(self, name: str, capacity: int | None = None, error_rate: float | None = None) -> Mirror | None:
        """Return the cached mirror entry, (re)opening it when needed."""
        entry = self.mirrors.get(name)
        if entry is not None and time.monotonic() - entry.checked_at < self.sync_interval:
            return entry

        with self.lock:
            entry = self.mirrors.get(name)
            if entry is not None:
                try:
                    current = file_identity(os.stat(self.path(name)))
                except OSError:
                    current = None
                if current == entry.identity:
                    if not self.replicate:
                        entry.trusted = self.read_marker(name, entry.file_id) is not None
                        entry.bf.synced = entry.trusted
                    entry.checked_at = time.monotonic()
                    return entry
                logger.info("local mirror %s was replaced on disk; reopening it", self.path(name))
                self.close(name)
            return self.open(name, capacity, error_rate)

    def close(self, name: str) -> None:
        with self.lock:
            entry = self.mirrors.pop(name, None)
            if entry is None:
                return
            if self.replicate and entry.trusted:
                self.write_marker(name, entry)
            try:
                entry.bf.close()
            except Exception as exc:
                logger.warning("failed to close local mmap filter %s: %s", name, exc)

    def close_all(self, name: str | None = None) -> None:
        with self.lock:
            for filter_name in [name] if name is not None else list(self.mirrors):
                self.close(filter_name)

    def flush(self, name: str | None = None) -> None:
        with self.lock:
            names = [name] if name is not None else list(self.mirrors)
            for filter_name in names:
                entry = self.mirrors.get(filter_name)
                if entry is None:
                    continue
                try:
                    entry.bf.flush()
                    if self.replicate and entry.trusted:
                        self.write_marker(filter_name, entry)
                except Exception as exc:
                    logger.warning("failed to flush local mmap filter %s: %s", filter_name, exc)

    def discard(self, name: str) -> None:
        """Close the mirror and delete its file and trust marker."""
        with self.lock:
            entry = self.mirrors.pop(name, None)
            if entry is not None:
                entry.bf.close()
            path = self.path(name)
            # Revoke trust first so other processes stop trusting the old file.
            remove_quietly(path + TRUST_SUFFIX)
            remove_quietly(path)

    def add_many(self, name: str, items: list[str | bytes]) -> None:
        # One retry covers a mirror that was swapped out underneath us (it gets
        # closed and reopened); losing a local write would cause false negatives.
        for _ in range(2):
            entry = self.entry(name)
            if entry is None:
                return
            try:
                entry.bf.add_many(items)
                return
            except RuntimeError:
                continue  # closed concurrently: reopen and retry
            except Exception as exc:
                logger.warning("failed to add items to local mmap filter %s: %s", name, exc)
                return
        logger.warning("failed to add items to local mmap filter %s: mirror kept closing", name)

    def mark_synced(self, name: str) -> bool:
        entry = self.entry(name)
        if entry is None:
            return False
        with self.lock:
            if not self.write_marker(name, entry):
                return False
            entry.trusted = entry.bf.synced = True
            return True

    def swap(self, temp_name: str, live_name: str) -> bool:
        """Move the temporary mirror (and its marker) over the live one."""
        temp_path = self.path(temp_name)
        live_path = self.path(live_name)
        with self.lock:
            self.close(temp_name)
            self.close(live_name)
            remove_quietly(live_path + TRUST_SUFFIX)

            if not os.path.exists(temp_path):
                logger.warning(
                    "no local mirror exists for %s; discarding the local mirror of %s%s",
                    temp_name,
                    live_name,
                    " (it reloads from Redis on the next lookup)" if self.replicate else " (lookups use Redis)",
                )
                remove_quietly(live_path)
                return True

            try:
                os.replace(temp_path, live_path)
            except OSError as exc:
                logger.error(
                    "local mmap swap %s -> %s failed after Redis rename succeeded: %s",
                    temp_path,
                    live_path,
                    exc,
                )
                return False
            logger.info("rotated local mmap %s -> %s", temp_path, live_path)

            result = True
            if os.path.exists(temp_path + TRUST_SUFFIX):
                try:
                    os.replace(temp_path + TRUST_SUFFIX, live_path + TRUST_SUFFIX)
                except OSError as exc:
                    logger.error("failed to move trust marker for %s: %s", live_name, exc)
                    result = False
            if self.entry(live_name) is None:
                logger.error("failed to reopen local mmap for %s after swap", live_name)
                result = False
            return result
