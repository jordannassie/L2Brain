from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from l2brain.storage.atomic_io import ParquetIOError, atomic_write_json, validate_parquet_file
from l2brain.storage.session_catalog import MANIFEST

DEPTH_SCHEMA = pa.schema(
    [
        ("session_id", pa.string()),
        ("local_seq", pa.int64()),
        ("instrument", pa.string()),
        ("ts_exchange_ms", pa.int64()),
        ("ts_local_ms", pa.int64()),
        ("side", pa.string()),
        ("operation", pa.string()),
        ("position", pa.int32()),
        ("price", pa.float64()),
        ("volume", pa.int64()),
        ("market_data_type", pa.string()),
        ("best_bid", pa.float64()),
        ("best_ask", pa.float64()),
        ("ingest_ts_ms", pa.int64()),
    ]
)

TRADE_SCHEMA = pa.schema(
    [
        ("session_id", pa.string()),
        ("local_seq", pa.int64()),
        ("instrument", pa.string()),
        ("ts_exchange_ms", pa.int64()),
        ("ts_local_ms", pa.int64()),
        ("market_data_type", pa.string()),
        ("price", pa.float64()),
        ("volume", pa.int64()),
        ("best_bid", pa.float64()),
        ("best_ask", pa.float64()),
        ("ingest_ts_ms", pa.int64()),
    ]
)


class ParquetSessionWriter:
    """Append-only atomic chunk writer (no read-and-rewrite of live files)."""

    def __init__(self, data_dir: Path, session_id: str, flush_rows: int, flush_seconds: float) -> None:
        self.data_dir = data_dir
        self.session_id = session_id
        self.flush_rows = flush_rows
        self.flush_seconds = flush_seconds
        self.session_dir = data_dir / "sessions" / session_id
        self.session_dir.mkdir(parents=True, exist_ok=True)
        self._depth_rows: list[dict[str, Any]] = []
        self._trade_rows: list[dict[str, Any]] = []
        self._last_flush = time.monotonic()
        self.bytes_written = 0
        self.depth_events_committed = 0
        self.trade_events_committed = 0
        self.durable_market_seq = 0
        self._depth_chunk_idx = 0
        self._trade_chunk_idx = 0
        self._closed = False
        self._lock = threading.Lock()
        self._manifest_path = self.session_dir / MANIFEST
        self._manifest: dict[str, Any] = {
            "session_id": session_id,
            "format": "chunk_v1",
            "depth_chunks": [],
            "trade_chunks": [],
            "legacy_readonly": [],
            "status": "open",
        }
        self._load_manifest()

    def _load_manifest(self) -> None:
        if self._manifest_path.exists():
            data = json.loads(self._manifest_path.read_text(encoding="utf-8"))
            self._manifest.update(data)
            self._depth_chunk_idx = len(self._manifest.get("depth_chunks", []))
            self._trade_chunk_idx = len(self._manifest.get("trade_chunks", []))
            self.depth_events_committed = int(self._manifest.get("depth_rows_committed", 0))
            self.trade_events_committed = int(self._manifest.get("trade_rows_committed", 0))
            self.durable_market_seq = int(self._manifest.get("durable_market_seq", 0))

    def write_session_meta(self, hello: dict[str, Any]) -> None:
        meta_path = self.session_dir / "session_meta.json"
        if meta_path.exists():
            return
        payload = {
            "session_id": self.session_id,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "instrument": hello.get("instrument"),
            "contract": hello.get("contract"),
            "client": hello.get("client"),
            "protocol_version": hello.get("protocol_version"),
        }
        atomic_write_json(meta_path, payload)
        self._persist_manifest()

    @property
    def is_closed(self) -> bool:
        return self._closed

    def append_depth(self, msg: dict[str, Any]) -> None:
        with self._lock:
            self._ensure_open()
            now_ms = int(time.time() * 1000)
            self._depth_rows.append(self._depth_row(msg, now_ms))

    def append_trade(self, msg: dict[str, Any]) -> None:
        with self._lock:
            self._ensure_open()
            now_ms = int(time.time() * 1000)
            self._trade_rows.append(self._trade_row(msg, now_ms))

    def _depth_row(self, msg: dict[str, Any], now_ms: int) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "local_seq": int(msg["local_seq"]),
            "instrument": str(msg["instrument"]),
            "ts_exchange_ms": int(msg.get("ts_exchange_ms") or 0),
            "ts_local_ms": int(msg.get("ts_local_ms") or now_ms),
            "side": str(msg["side"]),
            "operation": str(msg["operation"]),
            "position": int(msg["position"]),
            "price": float(msg["price"]),
            "volume": int(msg["volume"]),
            "market_data_type": str(msg.get("market_data_type", "")),
            "best_bid": float(msg.get("best_bid") or 0.0),
            "best_ask": float(msg.get("best_ask") or 0.0),
            "ingest_ts_ms": now_ms,
        }

    def _trade_row(self, msg: dict[str, Any], now_ms: int) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "local_seq": int(msg["local_seq"]),
            "instrument": str(msg["instrument"]),
            "ts_exchange_ms": int(msg.get("ts_exchange_ms") or 0),
            "ts_local_ms": int(msg.get("ts_local_ms") or now_ms),
            "market_data_type": str(msg.get("market_data_type", "")),
            "price": float(msg["price"]),
            "volume": int(msg["volume"]),
            "best_bid": float(msg.get("best_bid") or 0.0),
            "best_ask": float(msg.get("best_ask") or 0.0),
            "ingest_ts_ms": now_ms,
        }

    def should_flush(self) -> bool:
        with self._lock:
            total = len(self._depth_rows) + len(self._trade_rows)
            return total >= self.flush_rows or (
                total > 0 and (time.monotonic() - self._last_flush) >= self.flush_seconds
            )

    def flush(self) -> int:
        """Flush buffers to disk; returns highest market local_seq made durable."""
        with self._lock:
            if self._closed:
                return self.durable_market_seq
            max_seq = 0
            for row in self._depth_rows:
                max_seq = max(max_seq, int(row["local_seq"]))
            for row in self._trade_rows:
                max_seq = max(max_seq, int(row["local_seq"]))
            if self._depth_rows:
                self._write_chunk("depth", DEPTH_SCHEMA, self._depth_rows, self._depth_chunk_idx)
                self.depth_events_committed += len(self._depth_rows)
                self._depth_chunk_idx += 1
                self._depth_rows.clear()
            if self._trade_rows:
                self._write_chunk("trade", TRADE_SCHEMA, self._trade_rows, self._trade_chunk_idx)
                self.trade_events_committed += len(self._trade_rows)
                self._trade_chunk_idx += 1
                self._trade_rows.clear()
            if max_seq:
                self.durable_market_seq = max(self.durable_market_seq, max_seq)
            self._last_flush = time.monotonic()
            self._persist_manifest()
            return self.durable_market_seq

    def _write_chunk(
        self, kind: str, schema: pa.Schema, rows: list[dict[str, Any]], idx: int
    ) -> None:
        rel = f"chunks/{kind}_{idx:06d}.parquet"
        path = self.session_dir / rel
        tmp = path.with_suffix(".parquet.tmp")
        path.parent.mkdir(parents=True, exist_ok=True)
        table = pa.Table.from_pylist(rows, schema=schema)
        try:
            pq.write_table(table, tmp)
            if not validate_parquet_file(tmp):
                raise ParquetIOError(f"chunk failed validation: {rel}")
            import os

            os.replace(tmp, path)
        except Exception as exc:
            if tmp.exists():
                tmp.unlink(missing_ok=True)
            raise ParquetIOError(str(exc)) from exc
        self.bytes_written += path.stat().st_size
        key = "depth_chunks" if kind == "depth" else "trade_chunks"
        self._manifest.setdefault(key, []).append(rel)

    def _persist_manifest(self) -> None:
        self._manifest["depth_rows_committed"] = self.depth_events_committed
        self._manifest["trade_rows_committed"] = self.trade_events_committed
        self._manifest["durable_market_seq"] = self.durable_market_seq
        atomic_write_json(self._manifest_path, self._manifest)

    def _ensure_open(self) -> None:
        if self._closed:
            raise ParquetIOError("session writer closed")

    @property
    def buffer_depth_rows(self) -> int:
        return len(self._depth_rows)

    @property
    def buffer_trade_rows(self) -> int:
        return len(self._trade_rows)

    def storage_bytes(self) -> int:
        total = 0
        for p in self.session_dir.rglob("*"):
            if p.is_file() and not p.name.endswith(".tmp"):
                total += p.stat().st_size
        return total

    def close(self) -> None:
        if self._closed:
            return
        self.flush()
        self._manifest["status"] = "closed"
        self._manifest["closed_at"] = datetime.now(timezone.utc).isoformat()
        self._persist_manifest()
        self._closed = True