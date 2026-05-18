"""Prometheus text-format metrics for the MDFO control plane.

Exposed on :8081/metrics (separate from the control API on :8080).

Metric families
---------------
mdfo_ingress_messages_total{symbol_class}
    Total ring-slot messages consumed per symbol class (derived from per-shard
    msgs_processed in the control SHM, weighted by symbol class distribution).

mdfo_shard_latency_us_bucket{shard,le}
    Histogram of observed consumer lag (time since last producer heartbeat on
    the ingress→shard ring).  One observation per collect() call per shard.

mdfo_shard_ring_fullness{shard}
    Fraction [0, 1] of slots currently occupied on the ingress→shard ring.

mdfo_shard_credits_remaining{shard,consumer}
    Remaining flow-control credits on the ingress→shard ring
    (consumer label = "shard" for this segment).

mdfo_gap_total{shard,symbol}
    Cumulative sequence gaps detected.  Symbol label is "all" because the
    control block only tracks gaps at shard granularity.

mdfo_snapshot_fetches_total{symbol,outcome}
    Snapshot fetch/push requests (outcome = "ok" | "ring_full").

mdfo_consumer_lag_us{shard,consumer}
    Current lag in microseconds (gauge) on the ingress→shard ring.

SHM ring layout (RingBufferControl, 6 × 64-byte cache lines = 384 bytes)
-------------------------------------------------------------------------
  offset   0: uint64 capacity
  offset   8: uint64 slot_stride
  offset  16: uint32 abi_version
  offset  64: uint64 write_cursor   (cache line 1)
  offset 128: uint64 read_cursor    (cache line 2)
  offset 192: int64  credits        (cache line 3)
  offset 256: uint64 producer_heartbeat_ns  (cache line 4)
  offset 320: uint64 bp_drops_newest        (cache line 5)
  offset 328: uint64 bp_drops_oldest
"""
from __future__ import annotations

import ctypes
import ctypes.util
import mmap
import os
import struct
import sys
import threading
import time
from typing import Dict, List, Optional, Tuple

# ── RingBufferControl field offsets ─────────────────────────────────────────
_RBC_CAPACITY       = 0
_RBC_WRITE_CURSOR   = 64
_RBC_READ_CURSOR    = 128
_RBC_CREDITS        = 192
_RBC_HEARTBEAT_NS   = 256
_RBC_DROPS_NEWEST   = 320
_RBC_DROPS_OLDEST   = 328
_RBC_SIZE           = 384   # sizeof(RingBufferControl)

# Histogram bucket upper bounds in microseconds
_LAT_BUCKETS_US = [1, 5, 10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000]


# ── Metric primitives ────────────────────────────────────────────────────────

class _Counter:
    __slots__ = ("_v", "_lock")

    def __init__(self) -> None:
        self._v = 0.0
        self._lock = threading.Lock()

    def inc(self, amount: float = 1.0) -> None:
        with self._lock:
            self._v += amount

    def get(self) -> float:
        with self._lock:
            return self._v


class _Gauge:
    __slots__ = ("_v", "_lock")

    def __init__(self) -> None:
        self._v = 0.0
        self._lock = threading.Lock()

    def set(self, v: float) -> None:
        with self._lock:
            self._v = v

    def get(self) -> float:
        with self._lock:
            return self._v


class _Histogram:
    __slots__ = ("_counts", "_sum", "_count", "_lock")

    def __init__(self) -> None:
        self._counts: List[int] = [0] * (len(_LAT_BUCKETS_US) + 1)  # +1 for +Inf
        self._sum = 0.0
        self._count = 0
        self._lock = threading.Lock()

    def observe(self, v_us: float) -> None:
        with self._lock:
            self._sum += v_us
            self._count += 1
            for i, b in enumerate(_LAT_BUCKETS_US):
                if v_us <= b:
                    self._counts[i] += 1
            self._counts[-1] += 1  # +Inf always

    def snapshot(self) -> Tuple[List[int], float, int]:
        with self._lock:
            return list(self._counts), self._sum, self._count


# ── Metric family (labels → primitive) ──────────────────────────────────────

_LabelKey = Tuple[Tuple[str, str], ...]


class _Family:
    def __init__(self, name: str, kind: str, help_: str, cls) -> None:
        self.name = name
        self.kind = kind
        self.help = help_
        self._cls = cls
        self._metrics: Dict[_LabelKey, object] = {}
        self._lock = threading.Lock()

    def _key(self, labels: dict) -> _LabelKey:
        return tuple(sorted(labels.items()))

    def labels(self, **kwargs) -> object:
        k = self._key(kwargs)
        with self._lock:
            if k not in self._metrics:
                self._metrics[k] = self._cls()
            return self._metrics[k]

    def render_lines(self) -> List[str]:
        lines = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} {self.kind}"]
        with self._lock:
            items = list(self._metrics.items())
        for key, m in items:
            lstr = ",".join(f'{k}="{v}"' for k, v in key)
            lbrace = f"{{{lstr}}}" if lstr else ""
            if isinstance(m, (_Counter, _Gauge)):
                lines.append(f"{self.name}{lbrace} {m.get()}")
            elif isinstance(m, _Histogram):
                counts, s, c = m.snapshot()
                for i, b in enumerate(_LAT_BUCKETS_US):
                    bstr = f"{{{lstr},le=\"{b}\"}}" if lstr else f'{{le="{b}"}}'
                    lines.append(f"{self.name}_bucket{bstr} {counts[i]}")
                bstr_inf = f"{{{lstr},le=\"+Inf\"}}" if lstr else '{le="+Inf"}'
                lines.append(f"{self.name}_bucket{bstr_inf} {counts[-1]}")
                lines.append(f"{self.name}_sum{lbrace} {s}")
                lines.append(f"{self.name}_count{lbrace} {c}")
        return lines


class MetricsRegistry:
    def __init__(self) -> None:
        self._families: List[_Family] = []

    def counter(self, name: str, help_: str) -> _Family:
        f = _Family(name, "counter", help_, _Counter)
        self._families.append(f)
        return f

    def gauge(self, name: str, help_: str) -> _Family:
        f = _Family(name, "gauge", help_, _Gauge)
        self._families.append(f)
        return f

    def histogram(self, name: str, help_: str) -> _Family:
        f = _Family(name, "histogram", help_, _Histogram)
        self._families.append(f)
        return f

    def render(self) -> str:
        parts: List[str] = []
        for fam in self._families:
            parts.extend(fam.render_lines())
            parts.append("")
        return "\n".join(parts)


# ── Per-shard ring SHM reader ────────────────────────────────────────────────

def _shm_open_ro(posix_name: str) -> Optional[int]:
    """Open a POSIX SHM segment read-only; returns fd or None."""
    try:
        if sys.platform.startswith("linux"):
            return os.open(f"/dev/shm{posix_name}", os.O_RDONLY)
        _libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
        fd = _libc.shm_open(posix_name.encode(), os.O_RDONLY, 0)
        if fd < 0:
            return None
        return fd
    except OSError:
        return None


class _RingReader:
    """Maps one ring-buffer SHM segment and reads its control block."""

    def __init__(self, posix_name: str) -> None:
        self._name = posix_name
        self._mm: Optional[mmap.mmap] = None
        self._capacity = 0

    def _ensure_open(self) -> bool:
        if self._mm is not None:
            return True
        fd = _shm_open_ro(self._name)
        if fd is None:
            return False
        try:
            size = os.fstat(fd).st_size
            if size < _RBC_SIZE:
                os.close(fd)
                return False
            self._mm = mmap.mmap(fd, size, access=mmap.ACCESS_READ)
            self._capacity = struct.unpack_from("<Q", self._mm, _RBC_CAPACITY)[0]
        except OSError:
            return False
        finally:
            os.close(fd)
        return True

    def read(self) -> Optional[dict]:
        """Return dict with write_cursor, read_cursor, credits, heartbeat_ns,
        bp_drops_newest, bp_drops_oldest, capacity; or None if unavailable."""
        if not self._ensure_open():
            return None
        try:
            m = self._mm
            return {
                "capacity":         struct.unpack_from("<Q", m, _RBC_CAPACITY)[0],
                "write_cursor":     struct.unpack_from("<Q", m, _RBC_WRITE_CURSOR)[0],
                "read_cursor":      struct.unpack_from("<Q", m, _RBC_READ_CURSOR)[0],
                "credits":          struct.unpack_from("<q", m, _RBC_CREDITS)[0],
                "heartbeat_ns":     struct.unpack_from("<Q", m, _RBC_HEARTBEAT_NS)[0],
                "bp_drops_newest":  struct.unpack_from("<Q", m, _RBC_DROPS_NEWEST)[0],
                "bp_drops_oldest":  struct.unpack_from("<Q", m, _RBC_DROPS_OLDEST)[0],
            }
        except (OSError, struct.error, ValueError):
            self._mm = None  # reopen next time
            return None

    def close(self) -> None:
        if self._mm:
            self._mm.close()
            self._mm = None


# ── Symbol class classification ──────────────────────────────────────────────

def _symbol_class(sym: str) -> str:
    s = sym.upper()
    if s.endswith("USDT"):
        return "usdt"
    if s.endswith("BTC"):
        return "btc"
    if s.endswith("ETH"):
        return "eth"
    return "other"


# ── MetricsCollector ─────────────────────────────────────────────────────────

class MetricsCollector:
    """Bridges SHM data into Prometheus metric objects.

    Call collect() before each scrape (or on a background thread).
    Call record_snapshot_fetch(symbol, outcome) from RecoveryCoordinator.
    """

    def __init__(
        self,
        registry: MetricsRegistry,
        health_mon,
        num_shards: int,
        symbols_per_shard: Dict[int, List[str]],
    ) -> None:
        self._registry = registry
        self._health_mon = health_mon
        self._num_shards = num_shards
        self._symbols_per_shard = symbols_per_shard

        # Pre-compute per-class shard weight for ingress_messages_total.
        # weight[shard_id] = 1.0 / number_of_distinct_classes_in_that_shard
        self._shard_class: Dict[int, Dict[str, float]] = {}
        for sid, syms in symbols_per_shard.items():
            classes = {}
            for sym in syms:
                c = _symbol_class(sym)
                classes[c] = classes.get(c, 0) + 1
            total = len(syms) or 1
            self._shard_class[sid] = {c: n / total for c, n in classes.items()}

        # Cached msgs_processed per shard (to compute deltas for attribution)
        self._prev_msgs: Dict[int, int] = {i: 0 for i in range(num_shards)}

        # Ring readers: ingress → shard
        self._ring_readers: Dict[int, _RingReader] = {
            i: _RingReader(f"/mktdata_i2s_{i}") for i in range(num_shards)
        }

        # ── Metric families ──────────────────────────────────────────────────
        self.ingress_msgs = registry.counter(
            "mdfo_ingress_messages_total",
            "Total ring-slot messages processed, by symbol class",
        )
        self.shard_latency = registry.histogram(
            "mdfo_shard_latency_us",
            "Observed consumer lag on the ingress-to-shard ring (microseconds)",
        )
        self.ring_fullness = registry.gauge(
            "mdfo_shard_ring_fullness",
            "Fraction [0,1] of slots occupied on the ingress-to-shard ring",
        )
        self.credits_remaining = registry.gauge(
            "mdfo_shard_credits_remaining",
            "Remaining flow-control credits on the ingress-to-shard ring",
        )
        self.gap_total = registry.counter(
            "mdfo_gap_total",
            "Cumulative sequence gaps detected (per shard)",
        )
        self.snapshot_fetches = registry.counter(
            "mdfo_snapshot_fetches_total",
            "Snapshot push requests issued to the control ring",
        )
        self.consumer_lag = registry.gauge(
            "mdfo_consumer_lag_us",
            "Current lag in microseconds on the ingress-to-shard ring",
        )

    def record_snapshot_fetch(self, symbol: str, outcome: str) -> None:
        """Called by RecoveryCoordinator on each snapshot push attempt."""
        self.snapshot_fetches.labels(symbol=symbol.upper(), outcome=outcome).inc()

    def collect(self) -> None:
        """Sample SHM and update metrics. Safe to call from any thread."""
        now_ns = time.time_ns()
        health_snap = self._health_mon.snapshot()

        # Accumulate per-class message increments
        class_delta: Dict[str, float] = {}

        for shard_id in range(self._num_shards):
            h = health_snap.get(shard_id)
            msgs = h.msgs_processed if h else 0
            gaps = h.gaps_detected if h else 0

            # gaps counter (monotonic; set to current value)
            cur_gap = self.gap_total.labels(shard=str(shard_id), symbol="all")
            prev_gap = cur_gap.get()
            if gaps > prev_gap:
                cur_gap.inc(gaps - prev_gap)

            # ingress messages delta
            prev = self._prev_msgs[shard_id]
            delta = max(0, msgs - prev)
            self._prev_msgs[shard_id] = msgs
            for cls, weight in self._shard_class.get(shard_id, {}).items():
                class_delta[cls] = class_delta.get(cls, 0.0) + delta * weight

            # ring metrics
            rdata = self._ring_readers[shard_id].read()
            if rdata and rdata["capacity"] > 0:
                cap = rdata["capacity"]
                fill = (rdata["write_cursor"] - rdata["read_cursor"]) / cap
                self.ring_fullness.labels(shard=str(shard_id)).set(max(0.0, min(1.0, fill)))
                self.credits_remaining.labels(
                    shard=str(shard_id), consumer="shard"
                ).set(float(rdata["credits"]))

                hb = rdata["heartbeat_ns"]
                if hb > 0:
                    lag_us = max(0.0, (now_ns - hb) / 1_000.0)
                    self.consumer_lag.labels(
                        shard=str(shard_id), consumer="shard"
                    ).set(lag_us)
                    self.shard_latency.labels(shard=str(shard_id)).observe(lag_us)

        for cls, amount in class_delta.items():
            if amount > 0:
                self.ingress_msgs.labels(symbol_class=cls).inc(amount)

    def close(self) -> None:
        for r in self._ring_readers.values():
            r.close()
