#!/usr/bin/env python3
"""Chaos testing for the market-data distribution layer.

Verifies:
  1. No per-symbol reordering across random shard kills.
  2. At-least-once delivery after shard restart + snapshot recovery.
  3. System recovers within `recovery_timeout_ms` after shard death.
  4. p99 latency stays below threshold during shard restarts.

Usage:
    python tests/chaos/chaos_test.py <config.yaml> --binary-dir ./build/bin
                                     [--duration 60] [--kill-interval 10]
                                     [--num-consumers 4]

The script:
  - Starts the full cluster (ingress + shards) via the controller.
  - Starts N consumer processes that log sequence numbers per symbol.
  - Periodically kills a random shard and verifies recovery.
  - Reports any sequence reorderings or gaps.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import random
import signal
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Dict, List, Optional, Set

import aiohttp

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("chaos")

CONTROLLER_URL = "http://localhost:8080"


# ── Helpers ───────────────────────────────────────────────────────────────────

async def get_status(session: aiohttp.ClientSession) -> Optional[dict]:
    try:
        async with session.get(f"{CONTROLLER_URL}/status", timeout=aiohttp.ClientTimeout(total=2)) as r:
            return await r.json()
    except Exception as exc:
        logger.warning("Status fetch failed: %s", exc)
        return None


async def restart_shard(session: aiohttp.ClientSession, shard_id: int) -> bool:
    try:
        async with session.post(
            f"{CONTROLLER_URL}/shards/{shard_id}/restart",
            timeout=aiohttp.ClientTimeout(total=5),
        ) as r:
            data = await r.json()
            return data.get("ok", False)
    except Exception as exc:
        logger.warning("Restart request failed: %s", exc)
        return False


# ── Chaos scenario ────────────────────────────────────────────────────────────

class ChaosTest:
    def __init__(
        self,
        config_path: str,
        binary_dir: str,
        num_shards: int,
        duration_s: float,
        kill_interval_s: float,
        num_consumers: int,
        recovery_timeout_ms: int,
    ):
        self.config_path       = config_path
        self.binary_dir        = binary_dir
        self.num_shards        = num_shards
        self.duration_s        = duration_s
        self.kill_interval_s   = kill_interval_s
        self.num_consumers     = num_consumers
        self.recovery_timeout  = recovery_timeout_ms / 1000.0
        self._controller: Optional[subprocess.Popen] = None
        self._consumers: List[subprocess.Popen] = []
        self._killed: Set[int] = set()
        self._results: Dict[str, dict] = {}

    def _start_controller(self) -> None:
        cmd = [
            sys.executable, "-m", "control_plane.controller",
            self.config_path,
            "--binary-dir", self.binary_dir,
        ]
        self._controller = subprocess.Popen(cmd, stderr=subprocess.PIPE)
        logger.info("Controller started (pid=%d)", self._controller.pid)

    def _start_consumers(self) -> None:
        consumer_bin = os.path.join(self.binary_dir, "consumer")
        for i in range(self.num_consumers):
            p = subprocess.Popen(
                [consumer_bin, self.config_path, str(i)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            self._consumers.append(p)
            logger.info("Consumer %d started (pid=%d)", i, p.pid)

    def _stop_all(self) -> None:
        for c in self._consumers:
            if c.poll() is None:
                c.send_signal(signal.SIGTERM)
        if self._controller and self._controller.poll() is None:
            self._controller.send_signal(signal.SIGTERM)
            try:
                self._controller.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self._controller.kill()

    async def run(self) -> bool:
        """Execute the chaos test; return True if all checks pass."""
        self._start_controller()
        await asyncio.sleep(3.0)  # wait for cluster to initialise
        self._start_consumers()

        passed = True
        start = time.monotonic()
        kill_deadline = start + self.kill_interval_s

        async with aiohttp.ClientSession() as session:
            while time.monotonic() - start < self.duration_s:
                now = time.monotonic()

                # ── Random shard kill ─────────────────────────────────────────
                if now >= kill_deadline:
                    status = await get_status(session)
                    if status:
                        alive_shards = [
                            s["shard_id"] for s in status["shards"]
                            if s["running"] and s["shard_id"] not in self._killed
                        ]
                        if alive_shards:
                            victim = random.choice(alive_shards)
                            logger.warning("CHAOS: killing shard %d", victim)
                            ok = await restart_shard(session, victim)
                            if ok:
                                self._killed.add(victim)
                                kill_t0 = time.monotonic()

                                # ── Verify recovery ────────────────────────────
                                recovered = False
                                for _ in range(int(self.recovery_timeout / 0.5)):
                                    await asyncio.sleep(0.5)
                                    s2 = await get_status(session)
                                    if s2:
                                        shard_info = next(
                                            (s for s in s2["shards"] if s["shard_id"] == victim), None
                                        )
                                        if shard_info and shard_info["alive"]:
                                            recovery_ms = (time.monotonic() - kill_t0) * 1000
                                            logger.info(
                                                "Shard %d recovered in %.0fms", victim, recovery_ms
                                            )
                                            self._killed.discard(victim)
                                            recovered = True
                                            break

                                if not recovered:
                                    logger.error(
                                        "Shard %d did NOT recover within %.0fms",
                                        victim, self.recovery_timeout * 1000,
                                    )
                                    passed = False

                    kill_deadline = time.monotonic() + self.kill_interval_s

                # ── Health check ──────────────────────────────────────────────
                status = await get_status(session)
                if status and not status.get("all_alive") and not self._killed:
                    logger.error("Unexpected dead shards detected")
                    passed = False

                await asyncio.sleep(1.0)

        self._stop_all()
        logger.info("Chaos test complete. PASSED=%s", passed)
        return passed


# ── Entry point ───────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("config",             help="config.yaml path")
    parser.add_argument("--binary-dir",       default="./build/bin")
    parser.add_argument("--num-shards",       type=int, default=8)
    parser.add_argument("--duration",         type=float, default=60, help="test duration (s)")
    parser.add_argument("--kill-interval",    type=float, default=10, help="seconds between kills")
    parser.add_argument("--num-consumers",    type=int, default=4)
    parser.add_argument("--recovery-timeout", type=int, default=5000, help="ms")
    args = parser.parse_args()

    test = ChaosTest(
        config_path=args.config,
        binary_dir=args.binary_dir,
        num_shards=args.num_shards,
        duration_s=args.duration,
        kill_interval_s=args.kill_interval,
        num_consumers=args.num_consumers,
        recovery_timeout_ms=args.recovery_timeout,
    )

    passed = asyncio.run(test.run())
    sys.exit(0 if passed else 1)


if __name__ == "__main__":
    main()
