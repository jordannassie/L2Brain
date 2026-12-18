from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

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

META_SCHEMA = pa.schema(
    [
        ("session_id", pa.string()),
        ("started_at", pa.string()),
        ("instrument", pa.string()),
        ("contract", pa.string()),
        ("client", pa.string()),
        ("protocol_version", pa.int32()),
    ]
)


class ParquetSessionWriter:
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

    def write_session_meta(self, hello: dict[str, Any]) -> None:
        meta_path = self.session_dir / "session_meta.json"
        payload = {
            "session_id": self.session_id,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "instrument": hello.get("instrument"),
            "contract": hello.get("contract"),
            "client": hello.get("client"),
            "protocol_version": hello.get("protocol_version"),
        }
        meta_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    def append_depth(self, msg: dict[str, Any]) -> None:
        now_ms = int(time.time() * 1000)
        self._depth_rows.append(
            {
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
        )
        self._maybe_flush()

    def append_trade(self, msg: dict[str, Any]) -> None:
        now_ms = int(time.time() * 1000)
        self._trade_rows.append(
            {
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
        )
        self._maybe_flush()

    def _maybe_flush(self) -> None:
        total = len(self._depth_rows) + len(self._trade_rows)
        if total >= self.flush_rows or (time.monotonic() - self._last_flush) >= self.flush_seconds:
            self.flush()

    def flush(self) -> None:
        if self._depth_rows:
            path = self.session_dir / "depth_events.parquet"
            self._append_table(path, DEPTH_SCHEMA, self._depth_rows)
            self._depth_rows.clear()
        if self._trade_rows:
            path = self.session_dir / "trades.parquet"
            self._append_table(path, TRADE_SCHEMA, self._trade_rows)
            self._trade_rows.clear()
        self._last_flush = time.monotonic()

    def _append_table(self, path: Path, schema: pa.Schema, rows: list[dict[str, Any]]) -> None:
        table = pa.Table.from_pylist(rows, schema=schema)
        if path.exists():
            existing = pq.read_table(path)
            combined = pa.concat_tables([existing, table])
            pq.write_table(combined, path)
            self.bytes_written += table.nbytes
        else:
            pq.write_table(table, path)
            self.bytes_written += table.nbytes

    def storage_bytes(self) -> int:
        total = self.bytes_written
        for p in self.session_dir.rglob("*"):
            if p.is_file():
                total += p.stat().st_size
        return total

    def close(self) -> None:
        self.flush()