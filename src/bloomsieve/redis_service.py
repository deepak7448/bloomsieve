"""Backwards-compatible import location of :class:`BloomFilterService`.

The service now lives in :mod:`bloomsieve.service` (sync) and
:mod:`bloomsieve.aio` (asyncio); import both from :mod:`bloomsieve`.
"""

from .aio import AsyncBloomFilterService
from .service import BloomFilterService

__all__ = ["AsyncBloomFilterService", "BloomFilterService"]
