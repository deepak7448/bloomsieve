"""Bloomsieve: persistent mmap Bloom filters with optional RedisBloom integration.

The standalone :class:`BloomFilter` has no runtime dependencies.  The optional
:class:`BloomFilterService` layers RedisBloom on top and can use a local mmap
filter to reject definite-negative membership queries without a network request.
:class:`AsyncBloomFilterService` is the same service for asyncio applications.
"""

from .aio import AsyncBloomFilterService
from .core import BloomFilter, BloomFilterFileError
from .service import BloomFilterService
from .utils import MAX_HASHES, get_hash_indices, get_optimal_m_k

__version__ = "0.3.1"

__all__ = [
    "AsyncBloomFilterService",
    "BloomFilter",
    "BloomFilterFileError",
    "BloomFilterService",
    "MAX_HASHES",
    "__version__",
    "get_hash_indices",
    "get_optimal_m_k",
]
