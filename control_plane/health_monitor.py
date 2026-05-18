"""Heartbeat-based health monitor for shard processes.

Reads ShardStatus.heartbeat_ns from the control block SHM segment and
detects dead shards.  Calls back into ShardManager for restart decisions.
"""
from __future__ import annotations

import ctypes
import mmap
import os
import struct
import time
import logging
from typing import Callable, Dict, Optional

logger = logging.getLogger(__name__)

# ── Control-block SHM layout (must mirror C++ ControlBlock) ──────────────────
# ControlBlockHeader: 64 bytes
# ShardStatus[MAX_SHARDS]:  32 shards × 64 bytes = 2048 bytes
# SymbolEntry[MAX_SYMBOLS]: 512 × 24 bytes = 12288 bytes
# CmdRing: CmdRingControl(128) + 256×ControlCommand(40) = 10368 bytes
CTRL_HEADER_OFFSET   = 0
CTRL_HEADER_SIZE     = 64
SHARD_STATUS_OFFSET  = CTRL_HEADER_OFFSET + CTRL_HEADER_SIZE   # 64
SHARD_STATUS_SIZE    = 64   # one ShardStatus (one cache line)
MAX_SHARDS           = 32
CTRL_MAGIC           = 0xDEADC0DE

# ShardStatus field offsets within one 64-byte ShardStatus block
# struct ShardStatus {
#   atomic<uint64_t> heartbeat_ns;     // offset  0
#   atomic<uint64_t> msgs_processed;   // offset  8
#   atomic<uint64_t> gaps_detected;    // offset 16
#   atomic<uint32_t> pid;              // offset 24
#   atomic<uint32_t> state;            // offset 28
#   char _pad[...];
# }
OFFSET_HEARTBEAT   = 0
OFFSET_MSGS        = 8
OFFSET_GAPS        = 16
OFFSET_PID         = 24
OFFSET_STATE       = 28


class ShardHealth:
    def __init__(self, shard_id: int):
        self.shard_id = shard_id
        self.last_heartbeat_ns: int = 0
        self.msgs_processed: int = 0
        self.gaps_detected: int = 0
        self.pid: int = 0
        self.state: int = 0
        self.is_alive: bool = False
        self.consecutive_misses: int = 0


class HealthMonitor:
    """Polls control-block SHM for shard liveness."""

    SHM_NAME = "/mktdata_ctrl"

    def __init__(
        self,
        num_shards: int,
        dead_threshold_ms: int = 1000,
        poll_interval_ms: int = 100,
        on_shard_dead: Optional[Callable[[int], None]] = None,
        on_shard_recovered: Optional[Callable[[int], None]] = None,
    ):
        self.num_shards = num_shards
        self.dead_threshold_ns = dead_threshold_ms * 1_000_000
        self.poll_interval_s = poll_interval_ms / 1000.0
        self.on_shard_dead = on_shard_dead
        self.on_shard_recovered = on_shard_recovered

        self._mm: Optional[mmap.mmap] = None
        self._fd: Optional[int] = None
        self._shard_health: Dict[int, ShardHealth] = {
            i: ShardHealth(i) for i in range(num_shards)
        }
        self._running = False

    def open(self) -> None:
        """Open and map the control-block SHM segment."""
        import sys
        if sys.platform.startswith("linux"):
            fd = os.open(f"/dev/shm{self.SHM_NAME}", os.O_RDONLY)
        else:
            # macOS: POSIX SHM has no /dev/shm filesystem; must use shm_open().
            import ctypes, ctypes.util
            _libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
            fd = _libc.shm_open(self.SHM_NAME.encode(), os.O_RDONLY, 0)
            if fd < 0:
                err = ctypes.get_errno()
                raise OSError(err, os.strerror(err), self.SHM_NAME)
        self._fd = fd
        # mmap(fd, 0) — "map the whole segment" — works on Linux but raises
        # EINVAL on macOS because the kernel doesn't infer the length for POSIX
        # SHM file descriptors.  Use fstat to get the actual segment size.
        size = os.fstat(fd).st_size
        self._mm = mmap.mmap(fd, size, access=mmap.ACCESS_READ)
        # Validate magic
        magic = struct.unpack_from("<I", self._mm, 0)[0]
        if magic != CTRL_MAGIC:
            raise RuntimeError(
                f"Control block magic mismatch: {magic:#010x} != {CTRL_MAGIC:#010x}"
            )
        logger.info("HealthMonitor: control block mapped OK")

    def close(self) -> None:
        if self._mm:
            self._mm.close()
            self._mm = None
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None

    def _read_shard_status(self, shard_id: int) -> ShardHealth:
        """Read one ShardStatus from mmap."""
        base = SHARD_STATUS_OFFSET + shard_id * SHARD_STATUS_SIZE
        h = ShardHealth(shard_id)
        h.last_heartbeat_ns = struct.unpack_from("<Q", self._mm, base + OFFSET_HEARTBEAT)[0]
        h.msgs_processed    = struct.unpack_from("<Q", self._mm, base + OFFSET_MSGS)[0]
        h.gaps_detected     = struct.unpack_from("<Q", self._mm, base + OFFSET_GAPS)[0]
        h.pid               = struct.unpack_from("<I", self._mm, base + OFFSET_PID)[0]
        h.state             = struct.unpack_from("<I", self._mm, base + OFFSET_STATE)[0]
        return h

    def poll_once(self) -> Dict[int, ShardHealth]:
        """Read all shards' status and fire callbacks on state changes."""
        now_ns = time.time_ns()
        results = {}
        for shard_id in range(self.num_shards):
            prev = self._shard_health[shard_id]
            curr = self._read_shard_status(shard_id)

            age_ns = now_ns - curr.last_heartbeat_ns
            curr.is_alive = (curr.state == 2 and age_ns < self.dead_threshold_ns)

            if curr.is_alive:
                curr.consecutive_misses = 0
            else:
                curr.consecutive_misses = prev.consecutive_misses + 1

            # Fire callbacks on transitions
            if prev.is_alive and not curr.is_alive:
                logger.warning("Shard %d declared DEAD (age=%.1fms pid=%d)",
                               shard_id, age_ns / 1e6, curr.pid)
                if self.on_shard_dead:
                    self.on_shard_dead(shard_id)

            elif not prev.is_alive and curr.is_alive:
                logger.info("Shard %d RECOVERED (pid=%d)", shard_id, curr.pid)
                if self.on_shard_recovered:
                    self.on_shard_recovered(shard_id)

            self._shard_health[shard_id] = curr
            results[shard_id] = curr
        return results

    def run_forever(self) -> None:
        """Blocking poll loop; call in a dedicated thread."""
        self._running = True
        logger.info("HealthMonitor polling every %.0fms", self.poll_interval_s * 1000)
        while self._running:
            try:
                self.poll_once()
            except Exception as exc:
                logger.error("HealthMonitor poll error: %s", exc)
            time.sleep(self.poll_interval_s)

    def stop(self) -> None:
        self._running = False

    def snapshot(self) -> Dict[int, ShardHealth]:
        return dict(self._shard_health)

    def all_alive(self) -> bool:
        return all(h.is_alive for h in self._shard_health.values())
