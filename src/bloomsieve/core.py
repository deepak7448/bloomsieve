"""Core standalone Bloom filter implementation.

A Bloom filter is a probabilistic data structure that can answer membership
queries with a tunable false-positive rate and no false negatives (under
correct operation).  This module provides the :class:`BloomFilter` class, which
supports both pure in-memory operation and disk-backed memory-mapped (``mmap``)
persistence.
"""

from __future__ import annotations

import errno
import logging
import math
import mmap
import os
import struct
import threading
import uuid
from collections.abc import Iterable
from types import TracebackType

from .utils import MAX_HASHES, get_optimal_m_k, hash_pair

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows has no fcntl
    fcntl = None  # type: ignore[assignment]

try:
    import msvcrt
except ImportError:  # only Windows has msvcrt
    msvcrt = None  # type: ignore[assignment]

# What msvcrt.locking(LK_LOCK) raises when the range stays locked by another
# process through its 10 internal one-second retries.
_LOCK_BUSY = {errno.EACCES, getattr(errno, "EDEADLOCK", errno.EDEADLK)}

# Windows: writers lock one byte this far past the end of the file's data (header,
# bits, trailer).  Windows byte-range locks are mandatory: a read whose requested
# range covers a byte locked through another handle fails, and a buffered read
# requests a whole buffer (up to 128 KiB by default), so the byte must lie beyond
# any read anyone makes, older bloomsieve versions and other tools included.  It
# must also stay near the data: a fixed huge offset is past the largest file
# position some file systems accept (seeking fails with EINVAL).  Locking past the
# end of a file is allowed and does not grow it, and every process computes the
# same position from the header.
_WINDOWS_LOCK_GAP = 1 << 24  # 16 MiB

logger = logging.getLogger(__name__)

# Format 1, written by every release so far: 16 bytes, unsigned m (bit count) and
# unsigned k (hash count).
_HEADER = struct.Struct("<QQ")
_HEADER_SIZE = _HEADER.size

# Format 2, read since 0.4 but not written yet: a magic word, the format version
# and a hash function id, then m and k (24 bytes).  The hash id lets a later
# release add a faster hash without misreading older files, and the magic word
# makes non-filter files fail loudly.  A format 1 header can never start with the
# magic word: as the low bytes of m it would make m % 8 == 2, and format 1
# requires m % 8 == 0.  Older releases read a format 2 header as an absurd m and
# reject the file instead of misreading it.
_MAGIC = b"BLMS"
_HEADER_V2 = struct.Struct("<4sHHQQ")
_HASH_SHA256_KM = 0  # utils.hash_pair: SHA-256 with Kirsch-Mitzenmacher double hashing
_SUPPORTED_FORMATS = (1, 2)
_SUPPORTED_HASHES = (_HASH_SHA256_KM,)
#: Format of newly created files.  Switch to 2 once releases that cannot read
#: format 2 (0.3 and older) are no longer expected to share files.
_WRITE_FORMAT = 1


def _header_bytes(m: int, k: int, version: int) -> bytes:
    if version == 1:
        return _HEADER.pack(m, k)
    return _HEADER_V2.pack(_MAGIC, version, _HASH_SHA256_KM, m, k)


# Optional trailer after the bit array: a magic word and 16 random bytes that give
# every file a unique identity.  Inode numbers are not enough, because a deleted
# file's inode can be reused by the next file created.  Readers only map the header
# and bit array, so files with a trailer stay readable by older versions.
_FILE_ID_MAGIC = b"BSFILEID"
_FILE_ID_SIZE = len(_FILE_ID_MAGIC) + 16

#: Default permissions for new filter files.  Owner only, because anyone who can
#: write the file can set bits and make the filter answer "present" for anything.
DEFAULT_FILE_MODE = 0o600

# merge_bytes, fill_ratio: bytes handled per step.  Large enough to stay at C
# speed, small enough that a big filter is never copied whole.
_MERGE_BLOCK = 1 << 20


def _publish_file(
    path: str, m: int, k: int, replace: bool, mode: int = DEFAULT_FILE_MODE, version: int = _WRITE_FORMAT
) -> bool:
    """Write a complete, zeroed filter file with geometry ``(m, k)`` and move it into place.

    The file is created with permissions ``mode`` (the process umask still applies)
    and a header of format ``version``.

    With ``replace=False`` an existing file is never overwritten (the file is
    published with a hard link, which fails atomically if the target exists).
    Returns ``True`` when this call's file is the one now at ``path``.
    """
    tmp_path = f"{path}.{os.getpid()}.{uuid.uuid4().hex[:12]}.tmp"
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    try:
        with os.fdopen(fd, "wb") as fh:
            header = _header_bytes(m, k, version)
            fh.write(header)
            # Extending with truncate yields zero bytes without writing them, and
            # creates a sparse file where the filesystem supports it.
            fh.truncate(len(header) + m // 8)
            fh.seek(len(header) + m // 8)
            fh.write(_FILE_ID_MAGIC + os.urandom(16))
        if replace:
            os.replace(tmp_path, path)
            return True
        try:
            os.link(tmp_path, path)
            return True
        except FileExistsError:
            return False
        except OSError:
            # Filesystems without hard links: fall back to a best-effort
            # check-then-rename (there is a small race window here).
            if os.path.exists(path):
                return False
            os.replace(tmp_path, path)
            return True
    finally:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)


class BloomFilterFileError(ValueError):
    """Raised when an existing Bloom filter file cannot be read or is corrupt."""


class BloomFilter:
    """A standalone local Bloom filter.

    Arguments:
        capacity: Expected number of items stored in the filter (``n``).
        error_rate: Target false-positive probability (``p``), between 0 and 1 exclusive.
        filepath: Optional path of a memory-mapped file to back the filter with.  When
            ``None``, the filter lives purely in memory and is not persisted.  When the
            file already exists its stored configuration wins over ``capacity`` and
            ``error_rate`` so the same filter can be reopened consistently.
        mode: Permissions for a newly created file (default ``0o600``, owner only;
            the umask still applies).  An existing file keeps its permissions.  Use
            e.g. ``0o660`` to share a filter with processes of other users in the
            same group.  Anyone who can write the file can make the filter answer
            "possibly present" for any item.

    Attributes:
        m: Size of the bit array.
        k: Number of hash functions used.
        capacity, error_rate: The values passed to the constructor.  When an existing
            file is reopened these are *not* read back from it; ``m`` and ``k`` are the
            authoritative stored configuration.
        format_version: On-disk header format of the file (1 or 2; ``None`` for
            in-memory filters).  New files are written in format 1; format 2 files
            are read too.
        file_id: A random identifier stored in the file's trailer (``None`` for
            in-memory filters and for files written before 0.3).  A recreated
            file always gets a new one, even if the file system reuses the inode.
        newly_created: ``True`` when the filter has no pre-existing persistent state
            (in-memory filter, or a file that was freshly created).
        synced: ``True`` when the instance is expected to fully mirror any external
            copy of the same logical filter.  This is maintained by
            :class:`bloomsieve.BloomFilterService`; standalone users can ignore it.

    Notes on atomicity:
        A new file is written completely (header and zeroed bit array) under a
        temporary name and then published, so other processes never observe a
        half-initialised file.  Writes go to the OS page cache immediately and are
        flushed to the backing file on :meth:`flush`/:meth:`close`; a process crash
        before that may leave the file with a partially written bit region.  The
        16-byte header (``m``, ``k``) is validated against the file size when the
        filter is reopened; an unreadable or implausible header raises
        :class:`BloomFilterFileError`.

    Concurrency:
        Writes (:meth:`add`, :meth:`add_many`, :meth:`clear`) are serialised with an
        internal thread lock and, for file-backed filters, an exclusive lock on the
        file (``flock`` on POSIX, ``msvcrt.locking`` of one byte well past the data
        on Windows).  Several threads, and several processes mapping the same file,
        can therefore add concurrently without losing bits.  Lookups take no lock:
        bits are only ever set (outside :meth:`clear`), so a lookup can at worst
        miss an add that is still in flight.
        Do not :meth:`close` a filter while other threads are still using it.
    """

    def __init__(
        self,
        capacity: int,
        error_rate: float,
        filepath: str | None = None,
        mode: int = DEFAULT_FILE_MODE,
    ):
        self.capacity = capacity
        self.error_rate = error_rate
        self.filepath = filepath
        self.mode = mode

        self.m, self.k = get_optimal_m_k(capacity, error_rate)
        self.byte_size = self.m // 8
        self.total_size = _HEADER_SIZE + self.byte_size

        self._file = None
        self._mmap: mmap.mmap | None = None
        self._bitarray: bytearray | None = None
        # ``_buf`` is whichever of the two buffers is live; bit ``i`` lives in byte
        # ``_offset + i // 8`` so a single code path serves both storage modes.
        self._buf: mmap.mmap | bytearray | None = None
        self._offset = 0
        self._lock = threading.Lock()
        self.file_id: str | None = None
        self.format_version: int | None = None
        self._lock_fd: int | None = None  # Windows: unbuffered handle for msvcrt.locking

        self.newly_created = True
        self.synced = True

        if filepath:
            self._init_mmap()
        else:
            self._bitarray = bytearray(self.byte_size)
            self._buf = self._bitarray

    # ------------------------------------------------------------------ file setup

    def _init_mmap(self) -> None:
        if not self.filepath:
            return

        dir_name = os.path.dirname(self.filepath)
        if dir_name:
            os.makedirs(dir_name, exist_ok=True)

        # A missing file is created and initialised with the requested configuration.
        # If another process wins the race to create it, its file is used instead.
        created = False
        if not os.path.exists(self.filepath):
            created = self._publish_new_file(replace=False)

        # A file too small to contain a header is treated as truncated/corrupt.
        # Recover by recreating it and log the recovery so it is observable.
        if not created and os.path.getsize(self.filepath) < _HEADER_SIZE:
            logger.warning(
                "Bloom filter file %s is truncated (%d bytes); reinitialising with the requested configuration",
                self.filepath,
                os.path.getsize(self.filepath),
            )
            created = self._publish_new_file(replace=True)

        # Whether new or pre-existing, the file's stored configuration wins so the
        # same filter can be reopened consistently.
        self._load_existing_file()
        if created:
            self.newly_created = True
            self.synced = False

    def _publish_new_file(self, replace: bool) -> bool:
        assert self.filepath is not None
        return _publish_file(self.filepath, self.m, self.k, replace, self.mode)

    def _load_existing_file(self) -> None:
        # Unbuffered, so every read requests exactly the bytes it needs (see
        # _WINDOWS_LOCK_GAP).
        self._file = open(self.filepath, "r+b", buffering=0)
        try:
            self._file.seek(0)
            raw = self._file.read(_HEADER_V2.size)
            if raw.startswith(_MAGIC):
                _, version, hash_id, m, k = _HEADER_V2.unpack(raw)
                header_size = _HEADER_V2.size
            else:
                version, hash_id = 1, _HASH_SHA256_KM
                m, k = _HEADER.unpack(raw[:_HEADER_SIZE])
                header_size = _HEADER_SIZE
        except (struct.error, OSError) as exc:
            self._file.close()
            self._file = None
            raise BloomFilterFileError(f"unreadable Bloom filter header in {self.filepath!r}: {exc}") from exc

        if version not in _SUPPORTED_FORMATS or hash_id not in _SUPPORTED_HASHES:
            self._file.close()
            self._file = None
            what = f"format version {version}" if version not in _SUPPORTED_FORMATS else f"hash function {hash_id}"
            raise BloomFilterFileError(
                f"{self.filepath!r} uses {what}, which this version of bloomsieve cannot read; upgrade bloomsieve"
            )

        bit_area = m // 8
        full_size = header_size + bit_area
        file_size = os.fstat(self._file.fileno()).st_size
        if not (m >= 8 and m % 8 == 0 and 1 <= k <= MAX_HASHES and full_size <= file_size):
            self._file.close()
            self._file = None
            raise BloomFilterFileError(
                f"invalid Bloom filter header in {self.filepath!r}: m={m}, k={k}, file size={file_size}"
            )

        if self.m != m or self.k != k:
            logger.info(
                "Reopened %s with stored configuration (m=%d, k=%d); requested (m=%d, k=%d) was ignored",
                self.filepath,
                m,
                k,
                self.m,
                self.k,
            )

        self.m, self.k = m, k
        self.byte_size = bit_area
        self.total_size = full_size
        try:
            self._mmap = mmap.mmap(self._file.fileno(), self.total_size, access=mmap.ACCESS_WRITE)
        except (OSError, ValueError):
            self._file.close()
            self._file = None
            raise
        self._buf = self._mmap
        self._offset = header_size
        self.format_version = version
        if fcntl is None and msvcrt is not None:
            # A separate unbuffered handle: msvcrt.locking locks at the handle's OS
            # position, which a buffered file object does not always move on seek.
            self._lock_fd = os.open(self.filepath, os.O_RDWR | getattr(os, "O_BINARY", 0))
        self.file_id = self._read_file_id()
        self.newly_created = False
        self.synced = True

    def _read_file_id(self) -> str | None:
        assert self._file is not None
        self._file.seek(self.total_size)
        trailer = self._file.read(_FILE_ID_SIZE)
        if len(trailer) == _FILE_ID_SIZE and trailer.startswith(_FILE_ID_MAGIC):
            return trailer[len(_FILE_ID_MAGIC) :].hex()
        return None

    def _ensure_file_id(self) -> str:
        """Return the file's identifier, appending one first if the file has none.

        Files written before 0.3 have no trailer.  Appending it under the write
        lock is safe for other processes, which only map the header and bit array.
        """
        if self.file_id is not None:
            return self.file_id
        if self._file is None:
            raise RuntimeError("only file-backed filters have a file id")
        self._acquire_write()
        try:
            self.file_id = self._read_file_id()  # another process may have added it
            if self.file_id is None:
                trailer = _FILE_ID_MAGIC + os.urandom(16)
                self._file.seek(self.total_size)
                self._file.write(trailer)
                self._file.truncate(self.total_size + _FILE_ID_SIZE)
                self._file.flush()
                self.file_id = trailer[len(_FILE_ID_MAGIC) :].hex()
        finally:
            self._release_write()
        return self.file_id

    # ------------------------------------------------------------------ locking

    def _acquire_write(self) -> None:
        self._lock.acquire()
        try:
            if self._file is not None and fcntl is not None:
                fcntl.flock(self._file.fileno(), fcntl.LOCK_EX)
            elif self._lock_fd is not None:
                self._windows_lock(msvcrt.LK_LOCK)
        except BaseException:
            self._lock.release()
            raise

    def _release_write(self) -> None:
        try:
            if self._file is not None and fcntl is not None:
                fcntl.flock(self._file.fileno(), fcntl.LOCK_UN)
            elif self._lock_fd is not None:
                self._windows_lock(msvcrt.LK_UNLCK)
        finally:
            self._lock.release()

    def _windows_lock(self, mode: int) -> None:
        """Lock or unlock one byte ``_WINDOWS_LOCK_GAP`` past the file's data."""
        assert self._lock_fd is not None
        os.lseek(self._lock_fd, self.total_size + _FILE_ID_SIZE + _WINDOWS_LOCK_GAP, os.SEEK_SET)
        while True:
            try:
                msvcrt.locking(self._lock_fd, mode, 1)
                return
            except OSError as exc:
                if mode != msvcrt.LK_LOCK or exc.errno not in _LOCK_BUSY:
                    raise
                # Another process is still writing; keep waiting.

    def _live_buffer(self) -> mmap.mmap | bytearray:
        buf = self._buf
        if buf is None:
            raise RuntimeError("Bloom filter is closed")
        return buf

    # ------------------------------------------------------------------ operations

    def _set_bits(self, buf: mmap.mmap | bytearray, item: str | bytes) -> bool:
        # (h1 + i*h2) % m computed incrementally: identical indices to
        # utils.get_hash_indices, without big-integer multiplication.
        h1, h2 = hash_pair(item)
        m = self.m
        idx = h1 % m
        step = h2 % m
        off = self._offset
        changed = False
        for _ in range(self.k):
            pos = off + (idx >> 3)
            mask = 1 << (idx & 7)
            val = buf[pos]
            if not val & mask:
                buf[pos] = val | mask
                changed = True
            idx += step
            if idx >= m:
                idx -= m
        return changed

    def add(self, item: str | bytes) -> bool:
        """Add an item to the Bloom filter.

        Returns ``True`` if at least one bit changed from 0 to 1 (the item was not
        already present), ``False`` if all candidate bits were already set.

        Raises:
            TypeError: If ``item`` is neither ``str`` nor ``bytes``.
            RuntimeError: If the filter has been closed.
        """
        buf = self._live_buffer()
        self._acquire_write()
        try:
            return self._set_bits(buf, item)
        finally:
            self._release_write()

    def add_many(self, items: Iterable[str | bytes]) -> int:
        """Add several items, taking the write lock once for the whole batch.

        Returns the number of items that changed at least one bit (i.e. items that
        were not already present).  Much faster than calling :meth:`add` in a loop
        for file-backed filters, because the file lock is acquired only once.

        Raises:
            TypeError: If an item is neither ``str`` nor ``bytes``.  Items before the
                offending one have already been added.
            RuntimeError: If the filter has been closed.
        """
        buf = self._live_buffer()
        set_bits = self._set_bits
        added = 0
        self._acquire_write()
        try:
            for item in items:
                if set_bits(buf, item):
                    added += 1
        finally:
            self._release_write()
        return added

    def __contains__(self, item: str | bytes) -> bool:
        """Return whether the item is *possibly* present.

        A Bloom filter has no false negatives under correct operation: ``False`` is a
        definite negative.  ``True`` means the item may be present, and callers that
        need an exact answer should verify it against an authoritative source.

        Raises:
            TypeError: If ``item`` is neither ``str`` nor ``bytes``.
            RuntimeError: If the filter has been closed.
        """
        buf = self._live_buffer()
        h1, h2 = hash_pair(item)
        m = self.m
        idx = h1 % m
        step = h2 % m
        off = self._offset
        for _ in range(self.k):
            if not buf[off + (idx >> 3)] & (1 << (idx & 7)):
                return False
            idx += step
            if idx >= m:
                idx -= m
        return True

    def to_bytes(self) -> bytes:
        """Return a copy of the bit array (``byte_size`` bytes, without the header).

        Together with ``m`` and ``k`` this fully describes the filter; see
        :meth:`merge_bytes`.
        """
        buf = self._live_buffer()
        off = self._offset
        return bytes(buf[off : off + self.byte_size])

    def merge_bytes(self, data: bytes) -> None:
        """OR another filter's bit array into this one (a set union).

        ``data`` must come from :meth:`to_bytes` of a filter with the same ``m`` and
        ``k``; afterwards this filter answers "possibly present" for every item
        either filter contained.

        Raises:
            ValueError: If ``data`` is not exactly ``byte_size`` bytes long.
            RuntimeError: If the filter has been closed.
        """
        if len(data) != self.byte_size:
            raise ValueError(f"expected {self.byte_size} bytes of bit array, got {len(data)}")
        buf = self._live_buffer()
        off, size = self._offset, self.byte_size
        src = memoryview(data).cast("B")
        self._acquire_write()
        try:
            # OR block by block: a big filter is never held as one huge integer.
            for start in range(0, size, _MERGE_BLOCK):
                end = min(start + _MERGE_BLOCK, size)
                n = end - start
                merged = int.from_bytes(buf[off + start : off + end], "little") | int.from_bytes(
                    src[start:end], "little"
                )
                buf[off + start : off + end] = merged.to_bytes(n, "little")
        finally:
            self._release_write()

    def _count_set_bits(self) -> int:
        buf = self._live_buffer()
        off, size = self._offset, self.byte_size
        return sum(
            int.from_bytes(buf[off + start : off + min(start + _MERGE_BLOCK, size)], "little").bit_count()
            for start in range(0, size, _MERGE_BLOCK)
        )

    def fill_ratio(self) -> float:
        """Return the fraction of bits that are set (0.0-1.0).

        A filter filled to its ``capacity`` with the optimal ``k`` is about half
        full.  Well above 0.5 the false-positive rate climbs past ``error_rate``;
        that is the time to :meth:`clear` and refill, or move to a larger filter.
        Reads the whole bit array, so call it occasionally, not per item.

        Raises:
            RuntimeError: If the filter has been closed.
        """
        return self._count_set_bits() / self.m

    def approx_count(self) -> float:
        """Estimate how many distinct items have been added.

        Uses the Swamidass-Baldi estimate ``-(m / k) * ln(1 - X / m)``, where ``X``
        is the number of set bits.  Returns ``inf`` when every bit is set.  Reads
        the whole bit array, so call it occasionally, not per item.

        Raises:
            RuntimeError: If the filter has been closed.
        """
        set_bits = self._count_set_bits()
        if set_bits >= self.m:
            return math.inf
        return -(self.m / self.k) * math.log1p(-set_bits / self.m)

    def estimated_error_rate(self) -> float:
        """Return the current false-positive probability, ``fill_ratio() ** k``.

        Compare it with ``error_rate`` to see whether the filter is past capacity.

        Raises:
            RuntimeError: If the filter has been closed.
        """
        return self.fill_ratio() ** self.k

    def clear(self) -> None:
        """Reset all bits to zero.

        The header (and therefore the filter's configuration) is preserved.  When the
        filter mirrors a remote datasource, callers must repopulate it or the local
        state will disagree with the remote state.
        """
        buf = self._live_buffer()
        self._acquire_write()
        try:
            if self._mmap is not None:
                self._mmap[self._offset :] = bytes(self.byte_size)
                self._mmap.flush()
            else:
                buf[:] = bytes(self.byte_size)
        finally:
            self._release_write()

    def flush(self) -> None:
        """Persist dirty pages of the backing file to disk.

        Writes are applied to the kernel page cache immediately and are visible to
        other processes mapping the same file, but they are only guaranteed durable
        on disk after this method (or :meth:`close`) is called.
        """
        self._live_buffer()
        if self._mmap is not None:
            self._mmap.flush()

    def close(self) -> None:
        """Flush and close the backing file and memory map.

        Safe to call multiple times.
        """
        with self._lock:
            self._buf = None
            if self._mmap is not None:
                self._mmap.flush()
                self._mmap.close()
                self._mmap = None
            if self._file is not None:
                self._file.close()
                self._file = None
            if self._lock_fd is not None:
                os.close(self._lock_fd)
                self._lock_fd = None
            self._bitarray = None

    @property
    def closed(self) -> bool:
        """``True`` once :meth:`close` has been called."""
        return self._buf is None

    def __repr__(self) -> str:
        where = repr(self.filepath) if self.filepath else "memory"
        state = " closed" if self.closed else ""
        return f"<BloomFilter m={self.m} k={self.k} {where}{state}>"

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def __enter__(self) -> BloomFilter:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()
