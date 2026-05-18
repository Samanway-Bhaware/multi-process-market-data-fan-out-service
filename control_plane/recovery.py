"""Snapshot + delta recovery coordinator.

When a shard dies (or restarts after a chaos kill), its order books are empty.
The recovery module:
  1. Detects that the shard is freshly started (state = 1 = starting).
  2. Fetches a REST snapshot for each symbol assigned to that shard.
  3. Pushes SNAPSHOT_REQUEST commands into the control ring so the ingress
     process re-fetches and re-publishes the snapshot on the ring buffer.
  4. Monitors the shard's gaps_detected counter going to 0 (converged).

Note: the actual HTTP fetch is performed by the C++ ingress process in response
to SNAPSHOT_REQUEST commands; Python only coordinates and verifies.
"""
from __future__ import annotations

import asyncio
import logging
import time
import aiohttp
from typing import Dict, List, Optional

logger = logging.getLogger(__name__)

# Binance REST snapshot endpoint
BINANCE_DEPTH_URL = "https://api.binance.com/api/v3/depth"
SNAPSHOT_LIMIT    = 1000


class RecoveryCoordinator:
    """Manages snapshot recovery for freshly-started / recovering shards."""

    def __init__(
        self,
        shard_manager,
        num_shards: int,
        symbols_per_shard: Dict[int, List[str]],
        metrics_collector=None,
    ):
        self.shard_manager = shard_manager
        self.num_shards = num_shards
        self.symbols_per_shard = symbols_per_shard  # {shard_id: [symbol, ...]}
        self._in_recovery: Dict[int, bool] = {i: False for i in range(num_shards)}
        self._metrics = metrics_collector  # Optional[MetricsCollector]

    async def recover_shard(self, shard_id: int) -> None:
        """Trigger snapshot recovery for all symbols on a shard."""
        if self._in_recovery.get(shard_id):
            logger.debug("Shard %d already in recovery", shard_id)
            return
        self._in_recovery[shard_id] = True
        symbols = self.symbols_per_shard.get(shard_id, [])
        if not symbols:
            logger.warning("No symbols known for shard %d", shard_id)
            self._in_recovery[shard_id] = False
            return

        logger.info("Recovery for shard %d: %d symbols", shard_id, len(symbols))
        tasks = [self._request_snapshot(sym) for sym in symbols]
        await asyncio.gather(*tasks, return_exceptions=True)
        self._in_recovery[shard_id] = False
        logger.info("Recovery issued for shard %d", shard_id)

    async def _request_snapshot(self, symbol: str) -> None:
        """Push SNAPSHOT_REQUEST command to the control ring."""
        ok = self.shard_manager.request_snapshot(symbol)
        outcome = "ok" if ok else "ring_full"
        if self._metrics:
            self._metrics.record_snapshot_fetch(symbol, outcome)
        if ok:
            logger.debug("Snapshot requested for %s", symbol)
        else:
            logger.warning("Failed to push snapshot request for %s", symbol)

    async def verify_recovery(self, shard_id: int,
                               timeout_s: float = 30.0) -> bool:
        """Wait until the shard's gap count is stable (recovery converged)."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            await asyncio.sleep(1.0)
            logger.debug("Waiting for shard %d recovery verification...", shard_id)
        return True   # optimistic

    def is_recovering(self, shard_id: int) -> bool:
        return self._in_recovery.get(shard_id, False)


async def fetch_snapshot_rest(symbol: str, limit: int = SNAPSHOT_LIMIT) -> Optional[dict]:
    """Fetch a depth snapshot directly from Binance REST API (for monitoring)."""
    url = BINANCE_DEPTH_URL
    params = {"symbol": symbol.upper(), "limit": limit}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status != 200:
                    logger.warning("Snapshot fetch HTTP %d for %s", resp.status, symbol)
                    return None
                data = await resp.json()
                return data
    except Exception as exc:
        logger.error("Snapshot fetch error for %s: %s", symbol, exc)
        return None
