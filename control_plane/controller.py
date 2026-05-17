#!/usr/bin/env python3
"""Main control-plane daemon.

Responsibilities:
  - Launch the ingress process and all shard worker processes.
  - Monitor shard heartbeats (via HealthMonitor).
  - Restart dead shards and trigger snapshot recovery.
  - Expose a simple HTTP API for runtime control (conflation, status, etc.).
  - Perform graceful cluster shutdown on SIGTERM / SIGINT.

Usage:
    python -m control_plane.controller <config.yaml> [--binary-dir <dir>]
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Dict, Optional, Set

from aiohttp import web

from .config import Config
from .health_monitor import HealthMonitor
from .shard_manager import ShardManager
from .recovery import RecoveryCoordinator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("controller")


# ─── HTTP API routes ─────────────────────────────────────────────────────────

async def handle_status(request: web.Request) -> web.Response:
    mgr: ShardManager = request.app["shard_manager"]
    monitor: HealthMonitor = request.app["health_monitor"]
    health_snap = monitor.snapshot()
    shards = []
    for s in mgr.status():
        h = health_snap.get(s["shard_id"])
        shards.append({
            **s,
            "alive":            h.is_alive if h else False,
            "msgs_processed":   h.msgs_processed if h else 0,
            "gaps_detected":    h.gaps_detected if h else 0,
            "consecutive_misses": h.consecutive_misses if h else 0,
        })
    return web.json_response({"shards": shards, "all_alive": monitor.all_alive()})


async def handle_conflation(request: web.Request) -> web.Response:
    mgr: ShardManager = request.app["shard_manager"]
    data = await request.json()
    symbol = data.get("symbol", "")
    policy = data.get("policy", "FULL_L2")
    if not symbol:
        raise web.HTTPBadRequest(reason="symbol required")
    if policy not in ("FULL_L2", "TOP_OF_BOOK"):
        raise web.HTTPBadRequest(reason="policy must be FULL_L2 or TOP_OF_BOOK")
    ok = mgr.set_conflation(symbol, policy)
    return web.json_response({"ok": ok, "symbol": symbol, "policy": policy})


async def handle_restart_shard(request: web.Request) -> web.Response:
    mgr: ShardManager = request.app["shard_manager"]
    shard_id = int(request.match_info["shard_id"])
    mgr.restart_shard(shard_id)
    return web.json_response({"ok": True, "shard_id": shard_id})


async def handle_snapshot(request: web.Request) -> web.Response:
    mgr: ShardManager = request.app["shard_manager"]
    data = await request.json()
    symbol = data.get("symbol", "")
    if not symbol:
        raise web.HTTPBadRequest(reason="symbol required")
    ok = mgr.request_snapshot(symbol)
    return web.json_response({"ok": ok, "symbol": symbol})


# ─── Controller ──────────────────────────────────────────────────────────────

class Controller:
    def __init__(self, cfg: Config, config_path: str, binary_dir: str):
        self.cfg = cfg
        self.config_path = config_path
        self.binary_dir = binary_dir
        self._ingress_proc: Optional[subprocess.Popen] = None
        self._shutdown = asyncio.Event()

        # Build symbol→shard assignment for recovery coordinator
        self._symbols_per_shard = self._assign_symbols()

        shard_binary = os.path.join(binary_dir, "shard_worker")
        self.shard_mgr = ShardManager(cfg, config_path, shard_binary)

        self.health_mon = HealthMonitor(
            num_shards=cfg.shards.count,
            dead_threshold_ms=cfg.health.dead_threshold_ms,
            poll_interval_ms=cfg.health.heartbeat_interval_ms,
            on_shard_dead=self._on_shard_dead,
            on_shard_recovered=self._on_shard_recovered,
        )

        self.recovery = RecoveryCoordinator(
            shard_manager=self.shard_mgr,
            num_shards=cfg.shards.count,
            symbols_per_shard=self._symbols_per_shard,
        )

        self._dead_shards: Set[int] = set()
        self._loop: Optional[asyncio.AbstractEventLoop] = None

    def _assign_symbols(self) -> Dict[int, list]:
        """Compute HRW symbol→shard assignment."""
        from .shard_manager import CONFLATION_FULL_L2  # avoid circular
        # Inline HRW: re-implement mix64 in Python
        def mix64(h: int) -> int:
            h &= 0xFFFFFFFFFFFFFFFF
            h ^= h >> 33
            h = (h * 0xFF51AFD7ED558CCD) & 0xFFFFFFFFFFFFFFFF
            h ^= h >> 33
            h = (h * 0xC4CEB9FE1A85EC53) & 0xFFFFFFFFFFFFFFFF
            h ^= h >> 33
            return h

        def hrw(sym: str, n: int) -> int:
            sym_bytes = sym.upper().encode().ljust(16, b"\x00")[:16]
            h = int.from_bytes(sym_bytes[:8], "little") ^ int.from_bytes(sym_bytes[8:], "little")
            sym_hash = mix64(h)
            best, best_shard = 0, 0
            for i in range(n):
                score = mix64(sym_hash ^ mix64(i * 0xDEADBEEFCAFE))
                if score > best:
                    best, best_shard = score, i
            return best_shard

        result: Dict[int, list] = {i: [] for i in range(self.cfg.shards.count)}
        for sym in self.cfg.ingress.symbols:
            shard = hrw(sym, self.cfg.shards.count)
            result[shard].append(sym)
        for shard_id, syms in result.items():
            logger.info("Shard %d: %s", shard_id, syms)
        return result

    def _on_shard_dead(self, shard_id: int) -> None:
        self._dead_shards.add(shard_id)
        if self._loop:
            asyncio.run_coroutine_threadsafe(
                self.recovery.recover_shard(shard_id), self._loop
            )
        self.shard_mgr.on_shard_dead(shard_id)

    def _on_shard_recovered(self, shard_id: int) -> None:
        self._dead_shards.discard(shard_id)
        logger.info("Shard %d is back – triggering recovery", shard_id)
        if self._loop:
            asyncio.run_coroutine_threadsafe(
                self.recovery.recover_shard(shard_id), self._loop
            )

    def _start_ingress(self) -> None:
        ingress_binary = os.path.join(self.binary_dir, "ingress")
        self._ingress_proc = subprocess.Popen(
            [ingress_binary, self.config_path],
            stderr=subprocess.PIPE,
        )
        logger.info("Ingress started (pid=%d)", self._ingress_proc.pid)
        # Give ingress time to create SHM segments
        time.sleep(1.0)

    def _stop_ingress(self) -> None:
        if self._ingress_proc and self._ingress_proc.poll() is None:
            logger.info("Stopping ingress (pid=%d)", self._ingress_proc.pid)
            self._ingress_proc.send_signal(signal.SIGTERM)
            try:
                self._ingress_proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                self._ingress_proc.kill()

    async def run(self) -> None:
        self._loop = asyncio.get_event_loop()

        # Install signal handlers
        for sig in (signal.SIGTERM, signal.SIGINT):
            self._loop.add_signal_handler(sig, lambda: self._shutdown.set())

        # Start processes
        self._start_ingress()
        self.shard_mgr.start_all()

        # Open health monitor (needs SHM created by ingress)
        for attempt in range(20):
            try:
                self.health_mon.open()
                break
            except Exception as exc:
                if attempt == 19:
                    raise
                await asyncio.sleep(0.5)

        # Start health monitor in a background thread
        hm_thread = threading.Thread(target=self.health_mon.run_forever, daemon=True)
        hm_thread.start()

        # Start HTTP API
        app = web.Application()
        app["shard_manager"]  = self.shard_mgr
        app["health_monitor"] = self.health_mon
        app.router.add_get ("/status",                handle_status)
        app.router.add_post("/conflation",            handle_conflation)
        app.router.add_post("/shards/{shard_id}/restart", handle_restart_shard)
        app.router.add_post("/snapshot",              handle_snapshot)

        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", 8080)
        await site.start()
        logger.info("HTTP API listening on :8080")

        logger.info("Cluster ready. %d shards, %d symbols",
                    self.cfg.shards.count, len(self.cfg.ingress.symbols))

        await self._shutdown.wait()
        logger.info("Shutdown signal received")

        # Graceful shutdown
        self.health_mon.stop()
        self.shard_mgr.stop_all()
        self._stop_ingress()
        self.shard_mgr.close()
        await runner.cleanup()
        logger.info("Controller stopped")


def main() -> None:
    parser = argparse.ArgumentParser(description="Market-data distribution control plane")
    parser.add_argument("config", help="Path to config.yaml")
    parser.add_argument("--binary-dir", default="./build/bin",
                        help="Directory containing ingress / shard_worker binaries")
    args = parser.parse_args()

    cfg = Config.load(args.config)
    ctrl = Controller(cfg, args.config, args.binary_dir)
    asyncio.run(ctrl.run())


if __name__ == "__main__":
    main()
