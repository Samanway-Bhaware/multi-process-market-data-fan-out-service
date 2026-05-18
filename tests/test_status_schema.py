"""Contract test: GET /status response validates against docs/status_schema.json.

Run with pytest:
    pytest tests/test_status_schema.py -v

Requires:
    pip install aiohttp jsonschema pytest pytest-asyncio
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict
from unittest.mock import MagicMock, patch

import jsonschema
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

# Path to the schema, relative to this file's location.
_SCHEMA_PATH = Path(__file__).parent.parent / "docs" / "status_schema.json"


@pytest.fixture(scope="module")
def status_schema() -> Dict[str, Any]:
    with open(_SCHEMA_PATH) as f:
        return json.load(f)


# ── Helpers to build fake shard data ─────────────────────────────────────────

def _make_shard(shard_id: int, *, alive: bool = True, running: bool = True,
                pid: int = -1, restart_count: int = 0,
                uptime_s: float = 60.0, msgs: int = 5000, gaps: int = 0,
                misses: int = 0) -> dict:
    return {
        "shard_id":           shard_id,
        "running":            running,
        "pid":                1000 + shard_id if pid == -1 else pid,
        "restart_count":      restart_count,
        "uptime_s":           uptime_s,
        "alive":              alive,
        "msgs_processed":     msgs,
        "gaps_detected":      gaps,
        "consecutive_misses": misses,
    }


def _make_response(shards, all_alive: bool) -> dict:
    return {"shards": shards, "all_alive": all_alive}


# ── Schema validation unit tests ──────────────────────────────────────────────

class TestStatusSchema:
    def test_valid_all_alive(self, status_schema):
        data = _make_response(
            [_make_shard(i) for i in range(4)],
            all_alive=True,
        )
        jsonschema.validate(instance=data, schema=status_schema)

    def test_valid_one_dead(self, status_schema):
        shards = [_make_shard(0)] + [
            _make_shard(i, alive=False, misses=5) for i in range(1, 4)
        ]
        data = _make_response(shards, all_alive=False)
        jsonschema.validate(instance=data, schema=status_schema)

    def test_valid_pid_null(self, status_schema):
        shard = _make_shard(0, running=False, pid=None)  # type: ignore[arg-type]
        shard["pid"] = None
        data = _make_response([shard], all_alive=False)
        jsonschema.validate(instance=data, schema=status_schema)

    def test_valid_empty_shards(self, status_schema):
        data = _make_response([], all_alive=True)
        jsonschema.validate(instance=data, schema=status_schema)

    def test_missing_all_alive_fails(self, status_schema):
        data = {"shards": [_make_shard(0)]}
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(instance=data, schema=status_schema)

    def test_missing_shard_field_fails(self, status_schema):
        shard = _make_shard(0)
        del shard["msgs_processed"]
        data = _make_response([shard], all_alive=True)
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(instance=data, schema=status_schema)

    def test_extra_shard_field_fails(self, status_schema):
        shard = _make_shard(0)
        shard["unknown_field"] = "oops"
        data = _make_response([shard], all_alive=True)
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(instance=data, schema=status_schema)

    def test_negative_msgs_fails(self, status_schema):
        shard = _make_shard(0, msgs=-1)
        data = _make_response([shard], all_alive=True)
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(instance=data, schema=status_schema)

    def test_negative_gaps_fails(self, status_schema):
        shard = _make_shard(0, gaps=-1)
        data = _make_response([shard], all_alive=True)
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(instance=data, schema=status_schema)


# ── Live controller endpoint contract test ────────────────────────────────────

def _make_mock_app(shards_data, all_alive: bool) -> web.Application:
    """Build a minimal aiohttp app that mimics the /status handler."""
    from control_plane.controller import handle_status

    mock_mgr = MagicMock()
    mock_mgr.status.return_value = [
        {k: v for k, v in s.items()
         if k in ("shard_id", "running", "pid", "restart_count", "uptime_s")}
        for s in shards_data
    ]

    mock_mon = MagicMock()
    health_map = {}
    for s in shards_data:
        h = MagicMock()
        h.is_alive          = s["alive"]
        h.msgs_processed    = s["msgs_processed"]
        h.gaps_detected     = s["gaps_detected"]
        h.consecutive_misses = s["consecutive_misses"]
        health_map[s["shard_id"]] = h
    mock_mon.snapshot.return_value = health_map
    mock_mon.all_alive.return_value = all_alive

    app = web.Application()
    app["shard_manager"]  = mock_mgr
    app["health_monitor"] = mock_mon
    app.router.add_get("/status", handle_status)
    return app


@pytest.mark.asyncio
async def test_live_status_validates_schema(status_schema):
    """Start a real aiohttp server, call /status, and validate the JSON."""
    shards = [_make_shard(i) for i in range(2)]
    app = _make_mock_app(shards, all_alive=True)

    async with TestClient(TestServer(app)) as client:
        resp = await client.get("/status")
        assert resp.status == 200
        data = await resp.json()
        jsonschema.validate(instance=data, schema=status_schema)


@pytest.mark.asyncio
async def test_live_healthz_returns_ok():
    from control_plane.controller import handle_healthz
    app = web.Application()
    app.router.add_get("/healthz", handle_healthz)
    async with TestClient(TestServer(app)) as client:
        resp = await client.get("/healthz")
        assert resp.status == 200
        assert (await resp.json())["status"] == "ok"


@pytest.mark.asyncio
async def test_live_readyz_all_alive():
    from control_plane.controller import handle_readyz

    mock_mon = MagicMock()
    h = MagicMock()
    h.is_alive = True
    h.msgs_processed = 100
    mock_mon.snapshot.return_value = {0: h}

    app = web.Application()
    app["health_monitor"] = mock_mon
    app["num_shards"] = 1
    app.router.add_get("/readyz", handle_readyz)
    async with TestClient(TestServer(app)) as client:
        resp = await client.get("/readyz")
        assert resp.status == 200


@pytest.mark.asyncio
async def test_live_readyz_dead_shard():
    from control_plane.controller import handle_readyz

    mock_mon = MagicMock()
    h = MagicMock()
    h.is_alive = False
    h.msgs_processed = 0
    mock_mon.snapshot.return_value = {0: h}

    app = web.Application()
    app["health_monitor"] = mock_mon
    app["num_shards"] = 1
    app.router.add_get("/readyz", handle_readyz)
    async with TestClient(TestServer(app)) as client:
        resp = await client.get("/readyz")
        assert resp.status == 503
