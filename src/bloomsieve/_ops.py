"""Redis operations the service logic asks for, and helpers shared by both drivers.

The service logic (:mod:`bloomsieve._engine`) is written once, as generators that
*yield* the Redis operations below instead of calling a client.  A driver runs
the generator: :class:`bloomsieve.BloomFilterService` performs each operation
with a ``redis.Redis`` client, :class:`bloomsieve.AsyncBloomFilterService` awaits
it on a ``redis.asyncio.Redis`` client.  The result (or the exception) is sent
back into the generator, so ``try``/``except`` around a ``yield`` works as it
would around a direct call.
"""

from __future__ import annotations

from collections.abc import Generator, Iterable, Iterator
from dataclasses import dataclass, field
from typing import Any, Literal, TypeVar

try:
    from redis.exceptions import RedisError
except ImportError:  # pragma: no cover - redis is an optional dependency
    RedisError = OSError  # type: ignore[assignment,misc]

#: What a failed Redis call counts as.  ``OSError`` covers socket errors that a
#: client lets through (and builtin ``TimeoutError``/``ConnectionError``).
#: Anything else, such as a ``TypeError`` for a bad item, is a bug and propagates.
REDIS_ERRORS: tuple[type[BaseException], ...] = (RedisError, OSError)

OnError = Literal["assume_present", "assume_absent", "raise"]
ON_ERROR_VALUES = ("assume_present", "assume_absent", "raise")

CHUNK_SIZE = 1000
READ_BATCH = 500  # log entries per XREAD (each entry holds up to CHUNK_SIZE items)
ZERO_ID = "0-0"


@dataclass(frozen=True)
class Cmd:
    """Call ``client.<method>(*args, **kwargs)`` (or queue it on a pipeline)."""

    method: str
    args: tuple[Any, ...] = ()
    kwargs: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Script:
    """Run one of the service's registered Lua scripts (see ``SCRIPTS``)."""

    name: str
    keys: list[Any]
    args: list[Any]


@dataclass(frozen=True)
class Pipe:
    """Queue ``calls`` on ``client.pipeline(transaction=...)`` and execute it."""

    transaction: bool
    calls: list[Cmd | Script]


class _LockOp:
    def __init__(self, name: str) -> None:
        self.name = name

    def __repr__(self) -> str:
        return self.name


#: Take / release the service's sync lock.  The logic holds it across Redis
#: calls while it catches a mirror up, so it cannot be a plain thread lock in
#: the async service.  Always used as ``yield LOCK; try: ... finally: yield UNLOCK``.
LOCK = _LockOp("LOCK")
UNLOCK = _LockOp("UNLOCK")

Op = Cmd | Script | Pipe | _LockOp
T = TypeVar("T")
#: A piece of service logic: yields operations, receives their results, returns T.
Logic = Generator[Op, Any, T]


def cmd(method: str, *args: Any, **kwargs: Any) -> Cmd:
    return Cmd(method, args, kwargs)


# Delete the lock key only while it still holds our token (compare-and-delete).
RELEASE_LOCK_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
"""

# Write items: append them to the change log (only for filters that have a
# replication snapshot), then BF.MADD them.  The log entry is written first, so a
# failure can only leave an item in the log that is missing from the filter
# (an extra false positive on mirrors), never the other way round.
# KEYS: filter, snapshot, log.  ARGV: max log entries, items...
WRITE_SCRIPT = """
local id = ''
local dropped = 0
if redis.call('EXISTS', KEYS[2]) == 1 then
    if redis.call('XLEN', KEYS[3]) >= tonumber(ARGV[1]) then
        -- Nobody is compacting the log: stop replicating this filter.  Mirrors
        -- see the snapshot disappear and fall back to Redis.
        redis.call('DEL', KEYS[2], KEYS[3])
        dropped = 1
    else
        local fields = {}
        for i = 2, #ARGV do
            fields[#fields + 1] = ARGV[i]
            fields[#fields + 1] = ''
        end
        id = redis.call('XADD', KEYS[3], '*', unpack(fields))
    end
end
redis.call('BF.MADD', KEYS[1], unpack(ARGV, 2))
return {id, dropped}
"""

# Create the replication snapshot of a new generation unless one exists.
# KEYS: snapshot.  ARGV: generation, m, k.
CREATE_SNAPSHOT_SCRIPT = """
if redis.call('EXISTS', KEYS[1]) == 1 then
    return 0
end
redis.call('HSET', KEYS[1], 'gen', ARGV[1], 'm', ARGV[2], 'k', ARGV[3], 'cursor', '0-0', 'data', '')
return 1
"""

# Publish a newer snapshot and drop the log entries it covers.
# KEYS: snapshot, log.  ARGV: generation, cursor, bit array.
COMPACT_SCRIPT = """
if redis.call('HGET', KEYS[1], 'gen') ~= ARGV[1] then
    return 0
end
local function parse(id)
    local ms, seq = string.match(id, '^(%d+)-(%d+)$')
    return tonumber(ms), tonumber(seq)
end
local a_ms, a_seq = parse(redis.call('HGET', KEYS[1], 'cursor'))
local b_ms, b_seq = parse(ARGV[2])
if b_ms < a_ms or (b_ms == a_ms and b_seq <= a_seq) then
    return 0
end
redis.call('HSET', KEYS[1], 'cursor', ARGV[2], 'data', ARGV[3])
redis.call('XTRIM', KEYS[2], 'MINID', ARGV[2])
return 1
"""

#: Scripts a replicating service registers on its client, by ``Script.name``.
SCRIPTS = {
    "write": WRITE_SCRIPT,
    "create_snapshot": CREATE_SNAPSHOT_SCRIPT,
    "compact": COMPACT_SCRIPT,
}


def text(value: Any) -> str:
    return value.decode("utf-8") if isinstance(value, bytes) else str(value)


def stream_id(value: Any) -> tuple[int, int]:
    ms, _, seq = text(value).partition("-")
    return int(ms), int(seq or 0)


def chunks(items: Iterable[Any], size: int) -> Iterator[list[Any]]:
    chunk: list[Any] = []
    for item in items:
        chunk.append(item)
        if len(chunk) >= size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk


def _has_hash_tag(name: str) -> bool:
    start = name.find("{")
    if start == -1:
        return False
    end = name.find("}", start + 1)
    return end > start + 1


def redis_key(name: str, kind: str) -> str:
    # Keep the key in the filter's Redis Cluster hash slot: reuse the name's own
    # hash tag if it has one, otherwise make the whole name the tag (a key's
    # slot is the slot of its tag, and an untagged key hashes as a whole).
    if _has_hash_tag(name):
        return f"bloomsieve:{kind}:{name}"
    return f"bloomsieve:{{{name}}}:{kind}"


def snapshot_key(name: str) -> str:
    return redis_key(name, "snap")


def log_key(name: str) -> str:
    return redis_key(name, "log")
