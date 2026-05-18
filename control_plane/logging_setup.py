"""Structured logging setup for MDFO.

MDFO_LOG_FORMAT=json  → JSON lines emitted to stderr:
                         {"ts":…,"level":…,"proc":…,"shard":…,"sym":…,"seq":…,"msg":…}
MDFO_LOG_FORMAT=text  → human-readable (default)

Call configure() once at process start, before any loggers are used.
Log records may carry optional extra fields via the 'extra' kwarg:
    logger.info("gap", extra={"shard": 2, "sym": "BTCUSDT", "seq": 1234})
"""
from __future__ import annotations

import json
import logging
import os
import sys


_LEVEL_SHORT = {
    logging.DEBUG:    "DBG",
    logging.INFO:     "INF",
    logging.WARNING:  "WRN",
    logging.ERROR:    "ERR",
    logging.CRITICAL: "CRT",
}


class _JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        obj: dict = {
            "ts":    round(record.created, 6),
            "level": _LEVEL_SHORT.get(record.levelno, record.levelname),
            "proc":  record.name,
        }
        for field in ("shard", "sym", "seq"):
            val = getattr(record, field, None)
            if val is not None:
                obj[field] = val
        obj["msg"] = record.getMessage()
        if record.exc_info:
            obj["exc"] = self.formatException(record.exc_info)
        return json.dumps(obj, ensure_ascii=False)


def configure(level: int = logging.INFO) -> None:
    """Install root handler respecting MDFO_LOG_FORMAT env var."""
    fmt = os.environ.get("MDFO_LOG_FORMAT", "text").strip().lower()
    handler = logging.StreamHandler(sys.stderr)
    if fmt == "json":
        handler.setFormatter(_JsonFormatter())
    else:
        handler.setFormatter(logging.Formatter(
            "%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        ))
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level)
