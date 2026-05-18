"""Shard lifecycle management: placement, rebalancing, and restart."""
from __future__ import annotations

import os
import subprocess
import signal
import time
import logging
import struct
import mmap
from typing import Dict, List, Optional, Set

from .config import Config
from .health_monitor import ShardHealth

logger = logging.getLogger(__name__)

# ── Control-command ring constants (mirror C++ CmdRing) ──────────────────────
# ControlBlock layout offset for CmdRing:
#   64 (header) + 32*64 (ShardStatus) + 512*24 (SymbolEntry) = 64 + 2048 + 12288 = 14400
CMD_RING_OFFSET      = 14400
CMD_RING_CTRL_SIZE   = 128   # 2 × 64-byte cache lines
CMD_RING_SLOTS_OFFSET = CMD_RING_OFFSET + CMD_RING_CTRL_SIZE
CMD_RING_CAPACITY    = 256
CMD_SLOT_SIZE        = 40    # sizeof(ControlCommand)

# CtrlCmd enum values (mirror C++)
CMD_NOP             = 0
CMD_REASSIGN_SYMBOL = 1
CMD_PAUSE_SHARD     = 2
CMD_RESUME_SHARD    = 3
CMD_SNAPSHOT_REQ    = 4
CMD_SET_CONFLATION  = 5
CMD_GRACEFUL_STOP   = 6

CONFLATION_FULL_L2     = 0
CONFLATION_TOP_OF_BOOK = 1


class ShardProcess:
    """Wrapper around a shard worker OS process."""

    def __init__(self, shard_id: int, config_path: str, binary_path: str):
        self.shard_id = shard_id
        self.config_path = config_path
        self.binary_path = binary_path
        self.proc: Optional[subprocess.Popen] = None
        self.start_time: float = 0.0
        self.restart_count: int = 0

    def start(self) -> None:
        if self.proc and self.proc.poll() is None:
            logger.warning("Shard %d already running (pid=%d)", self.shard_id, self.proc.pid)
            return
        cmd = [self.binary_path, self.config_path, str(self.shard_id)]
        self.proc = subprocess.Popen(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        self.start_time = time.monotonic()
        self.restart_count += 1
        logger.info("Shard %d started (pid=%d, restart#%d)",
                    self.shard_id, self.proc.pid, self.restart_count)

    def stop(self, timeout: float = 5.0) -> None:
        if not self.proc or self.proc.poll() is not None:
            return
        logger.info("Sending SIGTERM to shard %d (pid=%d)", self.shard_id, self.proc.pid)
        self.proc.send_signal(signal.SIGTERM)
        try:
            self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            logger.warning("Shard %d did not stop in %.1fs – sending SIGKILL", self.shard_id, timeout)
            self.proc.kill()
            self.proc.wait()

    def is_running(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def uptime(self) -> float:
        return time.monotonic() - self.start_time if self.start_time else 0.0


class ShardManager:
    """Manages shard process lifecycle and issues control commands."""

    # POSIX SHM name (no filesystem path — opened via shm_open on macOS).
    SHM_POSIX_NAME = "/mktdata_ctrl"

    def __init__(self, cfg: Config, config_path: str, binary_path: str):
        self.cfg = cfg
        self._processes: Dict[int, ShardProcess] = {
            i: ShardProcess(i, config_path, binary_path)
            for i in range(cfg.shards.count)
        }
        self._mm: Optional[mmap.mmap] = None
        self._fd: Optional[int] = None

    # ── SHM command ring access ───────────────────────────────────────────────
    def _open_ctrl_shm(self) -> None:
        if self._mm:
            return
        try:
            import sys
            if sys.platform.startswith("linux"):
                fd = os.open(f"/dev/shm{self.SHM_POSIX_NAME}", os.O_RDWR)
            else:
                # macOS: no /dev/shm filesystem; use shm_open().
                import ctypes, ctypes.util
                _libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
                fd = _libc.shm_open(self.SHM_POSIX_NAME.encode(), os.O_RDWR, 0)
                if fd < 0:
                    err = ctypes.get_errno()
                    raise OSError(err, os.strerror(err), self.SHM_POSIX_NAME)
            self._fd = fd
            # mmap(fd, 0) raises EINVAL on macOS — use fstat for the size.
            size = os.fstat(fd).st_size
            self._mm = mmap.mmap(fd, size)
        except OSError as exc:
            logger.error("Cannot open control SHM: %s", exc)

    def _push_command(self, shard_id: int, cmd_type: int,
                      symbol: bytes = b"", arg1: int = 0, arg2: int = 0) -> bool:
        """Write a command into the CmdRing in shared memory."""
        self._open_ctrl_shm()
        if not self._mm:
            return False

        # Read write_pos (little-endian uint64 at CMD_RING_OFFSET)
        write_pos = struct.unpack_from("<Q", self._mm, CMD_RING_OFFSET)[0]
        read_pos  = struct.unpack_from("<Q", self._mm, CMD_RING_OFFSET + 64)[0]
        if write_pos - read_pos >= CMD_RING_CAPACITY:
            logger.warning("Command ring full – dropping command %d", cmd_type)
            return False

        # Encode ControlCommand (40 bytes):
        #   uint32 cmd, uint32 shard_id, char[16] symbol, uint64 arg1, uint64 arg2
        slot_idx = write_pos % CMD_RING_CAPACITY
        slot_offset = CMD_RING_SLOTS_OFFSET + slot_idx * CMD_SLOT_SIZE
        sym_padded = symbol[:16].ljust(16, b"\x00")
        data = struct.pack("<II16sQQ", cmd_type, shard_id, sym_padded, arg1, arg2)
        self._mm[slot_offset: slot_offset + CMD_SLOT_SIZE] = data

        # Advance write_pos (release store)
        struct.pack_into("<Q", self._mm, CMD_RING_OFFSET, write_pos + 1)
        self._mm.flush()
        return True

    # ── Process management ────────────────────────────────────────────────────
    def start_all(self) -> None:
        for sp in self._processes.values():
            sp.start()
        logger.info("All %d shards started", self.cfg.shards.count)

    def stop_all(self) -> None:
        # Send graceful stop commands first
        for shard_id in range(self.cfg.shards.count):
            self._push_command(shard_id, CMD_GRACEFUL_STOP)
        time.sleep(0.5)
        for sp in self._processes.values():
            sp.stop()
        logger.info("All shards stopped")

    def restart_shard(self, shard_id: int) -> None:
        sp = self._processes[shard_id]
        logger.warning("Restarting shard %d (was running=%s)", shard_id, sp.is_running())
        sp.stop()
        time.sleep(0.2)
        sp.start()

    def on_shard_dead(self, shard_id: int) -> None:
        """Called by HealthMonitor when a shard stops heartbeating."""
        logger.error("Shard %d is dead – initiating restart", shard_id)
        self.restart_shard(shard_id)

    # ── Runtime control commands ──────────────────────────────────────────────
    def set_conflation(self, symbol: str, policy: str) -> bool:
        arg1 = CONFLATION_TOP_OF_BOOK if policy == "TOP_OF_BOOK" else CONFLATION_FULL_L2
        sym_bytes = symbol.upper().encode()[:16]
        # Broadcast to all shards (shard_id=0xFFFFFFFF means broadcast in C++)
        return self._push_command(0xFFFFFFFF, CMD_SET_CONFLATION,
                                  symbol=sym_bytes, arg1=arg1)

    def graceful_stop_shard(self, shard_id: int) -> bool:
        return self._push_command(shard_id, CMD_GRACEFUL_STOP)

    def pause_shard(self, shard_id: int) -> bool:
        return self._push_command(shard_id, CMD_PAUSE_SHARD)

    def resume_shard(self, shard_id: int) -> bool:
        return self._push_command(shard_id, CMD_RESUME_SHARD)

    def request_snapshot(self, symbol: str) -> bool:
        sym_bytes = symbol.upper().encode()[:16]
        return self._push_command(0, CMD_SNAPSHOT_REQ, symbol=sym_bytes)

    # ── Rebalancing ───────────────────────────────────────────────────────────
    def rebalance(self, dead_shards: Set[int]) -> None:
        """Called when shard(s) are dead; logs the affected symbols."""
        if not dead_shards:
            return
        logger.info("Rebalancing after dead shards: %s", dead_shards)
        # In production: read symbol-to-shard table from control block,
        # reassign symbols on dead shards to surviving shards using HRW on
        # the live shard set, then write CMD_REASSIGN_SYMBOL for each.
        # Here we just log and restart.
        for shard_id in dead_shards:
            if not self._processes[shard_id].is_running():
                self.restart_shard(shard_id)

    # ── Status ────────────────────────────────────────────────────────────────
    def status(self) -> List[dict]:
        return [
            {
                "shard_id":      sp.shard_id,
                "running":       sp.is_running(),
                "pid":           sp.proc.pid if sp.proc else None,
                "restart_count": sp.restart_count,
                "uptime_s":      round(sp.uptime(), 1),
            }
            for sp in self._processes.values()
        ]

    def close(self) -> None:
        if self._mm:
            self._mm.close()
        if self._fd is not None:
            os.close(self._fd)
