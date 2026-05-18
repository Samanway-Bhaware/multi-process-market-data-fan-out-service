"""Control-plane configuration (mirrors C++ Config struct)."""
from __future__ import annotations
import yaml
from dataclasses import dataclass, field
from typing import Dict, List


@dataclass
class IngressConfig:
    ws_host: str = "stream.binance.com"
    ws_port: str = "9443"
    rest_host: str = "api.binance.com"
    rest_port: str = "443"
    symbols: List[str] = field(default_factory=list)
    reconnect_delay_ms: int = 1000
    snapshot_depth_limit: int = 1000


@dataclass
class ShardConfig:
    count: int = 8
    ring_capacity: int = 65536
    use_hugepages: bool = False
    cpu_base: int = 0
    pin_cpus: bool = True


@dataclass
class ConsumerConfig:
    max_count: int = 16
    initial_credits: int = 8192
    refill_threshold: int = 4096


@dataclass
class ConflationConfig:
    default: str = "FULL_L2"
    symbol_overrides: Dict[str, str] = field(default_factory=dict)


@dataclass
class HealthConfig:
    heartbeat_interval_ms: int = 100
    dead_threshold_ms: int = 1000
    recovery_timeout_ms: int = 5000


@dataclass
class Config:
    ingress: IngressConfig = field(default_factory=IngressConfig)
    shards: ShardConfig = field(default_factory=ShardConfig)
    consumers: ConsumerConfig = field(default_factory=ConsumerConfig)
    conflation: ConflationConfig = field(default_factory=ConflationConfig)
    health: HealthConfig = field(default_factory=HealthConfig)

    @staticmethod
    def load(path: str) -> "Config":
        with open(path) as f:
            raw = yaml.safe_load(f)
        cfg = Config()

        if ing := raw.get("ingress"):
            cfg.ingress = IngressConfig(
                ws_host=ing.get("ws_host", "stream.binance.com"),
                ws_port=str(ing.get("ws_port", "9443")),
                rest_host=ing.get("rest_host", "api.binance.com"),
                rest_port=str(ing.get("rest_port", "443")),
                symbols=ing.get("symbols", []),
                reconnect_delay_ms=ing.get("reconnect_delay_ms", 1000),
                snapshot_depth_limit=ing.get("snapshot_depth_limit", 1000),
            )
        if shard := raw.get("shards"):
            cfg.shards = ShardConfig(
                count=shard.get("count", 8),
                ring_capacity=shard.get("ring_capacity", 65536),
                use_hugepages=shard.get("use_hugepages", False),
                cpu_base=shard.get("cpu_base", 0),
                pin_cpus=shard.get("pin_cpus", True),
            )
        if cons := raw.get("consumers"):
            cfg.consumers = ConsumerConfig(
                max_count=cons.get("max_count", 16),
                initial_credits=cons.get("initial_credits", 8192),
                refill_threshold=cons.get("refill_threshold", 4096),
            )
        if conf := raw.get("conflation"):
            overrides = {k: v for k, v in conf.items() if k != "default"}
            cfg.conflation = ConflationConfig(
                default=conf.get("default", "FULL_L2"),
                symbol_overrides=overrides,
            )
        if health := raw.get("health"):
            cfg.health = HealthConfig(
                heartbeat_interval_ms=health.get("heartbeat_interval_ms", 100),
                dead_threshold_ms=health.get("dead_threshold_ms", 1000),
                recovery_timeout_ms=health.get("recovery_timeout_ms", 5000),
            )
        return cfg
