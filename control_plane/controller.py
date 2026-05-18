#!/usr/bin/env python3
"""Main control-plane daemon.

Responsibilities:
  - Launch the ingress process and all shard worker processes.
  - Monitor shard heartbeats (via HealthMonitor).
  - Restart dead shards and trigger snapshot recovery.
  - Expose a control HTTP API on :8080 (status, conflation, restart, snapshot).
  - Expose a Prometheus /metrics endpoint on :8081.
  - Expose /healthz and /readyz on :8080.
  - Perform graceful cluster shutdown on SIGTERM / SIGINT.

Usage:
    python -m control_plane.controller <config.yaml> [--binary-dir <dir>]

Environment:
    MDFO_LOG_FORMAT=json|text   Structured JSON logging (default: text)
"""
from __future__ import annotations

import argparse
import asyncio
import json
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
from .logging_setup import configure as _configure_logging
from .metrics import MetricsCollector, MetricsRegistry
from .recovery import RecoveryCoordinator
from .shard_manager import ShardManager

import logging

_configure_logging()
logger = logging.getLogger("controller")


# ─── Control API routes (:8080) ───────────────────────────────────────────────

async def handle_status(request: web.Request) -> web.Response:
    mgr: ShardManager = request.app["shard_manager"]
    monitor: HealthMonitor = request.app["health_monitor"]
    health_snap = monitor.snapshot()
    shards = []
    for s in mgr.status():
        h = health_snap.get(s["shard_id"])
        shards.append({
            **s,
            "alive":              h.is_alive if h else False,
            "msgs_processed":     h.msgs_processed if h else 0,
            "gaps_detected":      h.gaps_detected if h else 0,
            "consecutive_misses": h.consecutive_misses if h else 0,
        })
    return web.json_response({"shards": shards, "all_alive": monitor.all_alive()})


async def handle_healthz(request: web.Request) -> web.Response:
    """Process-alive probe: always 200 while the event loop is running."""
    return web.json_response({"status": "ok"})


async def handle_readyz(request: web.Request) -> web.Response:
    """Readiness probe: 200 only when all shards are heartbeating and
    have processed at least one message (implying a consumer is reading)."""
    monitor: HealthMonitor = request.app["health_monitor"]
    snap = monitor.snapshot()
    num_shards: int = request.app["num_shards"]

    not_alive = [sid for sid, h in snap.items() if not h.is_alive]
    not_consuming = [sid for sid, h in snap.items()
                     if h.is_alive and h.msgs_processed == 0]

    if not_alive or not_consuming:
        body = {
            "status": "not_ready",
            "shards_dead": not_alive,
            "shards_no_consumer": not_consuming,
        }
        return web.json_response(body, status=503)

    return web.json_response({"status": "ready", "shards": num_shards})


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


# ─── Metrics route (:8081) ────────────────────────────────────────────────────

async def handle_metrics(request: web.Request) -> web.Response:
    collector: MetricsCollector = request.app["metrics_collector"]
    collector.collect()
    body = collector._registry.render()  # type: ignore[attr-defined]
    return web.Response(
        text=body,
        content_type="text/plain",
        charset="utf-8",
        headers={"X-Content-Type-Options": "nosniff"},
    )


# ─── Controller ───────────────────────────────────────────────────────────────

class Controller:
    def __init__(self, cfg: Config, config_path: str, binary_dir: str):
        self.cfg = cfg
        self.config_path = config_path
        self.binary_dir = binary_dir
        self._ingress_proc: Optional[subprocess.Popen] = None
        self._shutdown = asyncio.Event()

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

        # Metrics registry shared between collector and the /metrics handler
        self._registry = MetricsRegistry()
        self.metrics = MetricsCollector(
            registry=self._registry,
            health_mon=self.health_mon,
            num_shards=cfg.shards.count,
            symbols_per_shard=self._symbols_per_shard,
        )

        self.recovery = RecoveryCoordinator(
            shard_manager=self.shard_mgr,
            num_shards=cfg.shards.count,
            symbols_per_shard=self._symbols_per_shard,
            metrics_collector=self.metrics,
        )

        self._dead_shards: Set[int] = set()
        self._loop: Optional[asyncio.AbstractEventLoop] = None

    # ── Symbol assignment (HRW) ───────────────────────────────────────────────

    def _assign_symbols(self) -> Dict[int, list]:
        def mix64(h: int) -> int:
            h &= 0xFFFFFFFFFFFFFFFF
            h ^= h >> 33
            h = (h * 0xFF51AFD7ED558CCD) & 0xFFFFFFFFFFFFFFFF
            h ^= h >> 33
            h = (h * 0xC4CEB9FE1A85EC53) & 0xFFFFFFFFFFFFFFFF
            h ^= h >> 33
            return h

        def hrw(sym: str, n: int) -> int:
            b = sym.upper().encode().ljust(16, b"\x00")[:16]
            h = int.from_bytes(b[:8], "little") ^ int.from_bytes(b[8:], "little")
            sym_hash = mix64(h)
            best, best_shard = 0, 0
            for i in range(n):
                score = mix64(sym_hash ^ mix64(i * 0xDEADBEEFCAFE))
                if score > best:
                    best, best_shard = score, i
            return best_shard

        result: Dict[int, list] = {i: [] for i in range(self.cfg.shards.count)}
        for sym in self.cfg.ingress.symbols:
            result[hrw(sym, self.cfg.shards.count)].append(sym)
        for sid, syms in result.items():
            logger.info("Shard %d: %s", sid, syms)
        return result

    # ── Shard lifecycle callbacks ─────────────────────────────────────────────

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

    # ── Ingress process management ────────────────────────────────────────────

    def _start_ingress(self) -> None:
        ingress_binary = os.path.join(self.binary_dir, "ingress")
        self._ingress_proc = subprocess.Popen(
            [ingress_binary, self.config_path],
            stderr=subprocess.PIPE,
        )
        logger.info("Ingress started (pid=%d)", self._ingress_proc.pid)
        time.sleep(1.0)

    def _stop_ingress(self) -> None:
        if self._ingress_proc and self._ingress_proc.poll() is None:
            logger.info("Stopping ingress (pid=%d)", self._ingress_proc.pid)
            self._ingress_proc.send_signal(signal.SIGTERM)
            try:
                self._ingress_proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                self._ingress_proc.kill()

    # ── Main run loop ─────────────────────────────────────────────────────────

    async def run(self) -> None:
        self._loop = asyncio.get_event_loop()

        for sig in (signal.SIGTERM, signal.SIGINT):
            self._loop.add_signal_handler(sig, lambda: self._shutdown.set())

        self._start_ingress()
        self.shard_mgr.start_all()

        for attempt in range(20):
            try:
                self.health_mon.open()
                break
            except Exception:
                if attempt == 19:
                    raise
                await asyncio.sleep(0.5)

        hm_thread = threading.Thread(target=self.health_mon.run_forever, daemon=True)
        hm_thread.start()

        # ── Control API :8080 ─────────────────────────────────────────────────
        ctrl_app = web.Application()
        ctrl_app["shard_manager"]     = self.shard_mgr
        ctrl_app["health_monitor"]    = self.health_mon
        ctrl_app["num_shards"]        = self.cfg.shards.count
        ctrl_app["metrics_collector"] = self.metrics
        ctrl_app.router.add_get ("/status",                    handle_status)
        ctrl_app.router.add_get ("/healthz",                   handle_healthz)
        ctrl_app.router.add_get ("/readyz",                    handle_readyz)
        ctrl_app.router.add_post("/conflation",                handle_conflation)
        ctrl_app.router.add_post("/shards/{shard_id}/restart", handle_restart_shard)
        ctrl_app.router.add_post("/snapshot",                  handle_snapshot)

        ctrl_runner = web.AppRunner(ctrl_app)
        await ctrl_runner.setup()
        await web.TCPSite(ctrl_runner, "0.0.0.0", 8080).start()
        logger.info("Control API listening on :8080")

        # ── Metrics :8081 ─────────────────────────────────────────────────────
        metrics_app = web.Application()
        metrics_app["metrics_collector"] = self.metrics
        metrics_app._registry = self._registry  # type: ignore[attr-defined]
        metrics_app.router.add_get("/metrics", handle_metrics)

        metrics_runner = web.AppRunner(metrics_app)
        await metrics_runner.setup()
        await web.TCPSite(metrics_runner, "0.0.0.0", 8081).start()
        logger.info("Prometheus metrics listening on :8081/metrics")

        logger.info("Cluster ready. %d shards, %d symbols",
                    self.cfg.shards.count, len(self.cfg.ingress.symbols))

        await self._shutdown.wait()
        logger.info("Shutdown signal received")

        self.health_mon.stop()
        self.shard_mgr.stop_all()
        self._stop_ingress()
        self.shard_mgr.close()
        self.metrics.close()
        await ctrl_runner.cleanup()
        await metrics_runner.cleanup()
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
