"""Build labeled features.parquet from recorded depth/trades (historical + incremental)."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from l2brain.book.orderbook import OrderBook
from l2brain.features.engine import FeatureEngine
from l2brain.instruments import instrument_root

MIN_PROFIT_TICKS_DEFAULT = 20
LABEL_HORIZON_EVENTS = 80


def _row_from_snap(session_id: str, instrument: str, snap, local_seq: int) -> dict[str, Any]:
    root = instrument_root(instrument)
    return {
        "session_id": session_id,
        "instrument_root": root,
        "ts_ms": snap.ts_ms,
        "local_seq": local_seq,
        "imbalance_l5": snap.imbalance_l5,
        "spread": snap.spread,
        "velocity": snap.velocity,
        "volatility": snap.volatility,
        "sweep_score": snap.sweep_score,
        "agg_buy_vol": snap.agg_buy_vol,
        "agg_sell_vol": snap.agg_sell_vol,
        "wall_bid_dist_ticks": snap.wall_bid_dist_ticks,
        "wall_ask_dist_ticks": snap.wall_ask_dist_ticks,
        "mid": snap.mid,
        "label": 0,
        "fwd_return_ticks": 0.0,
    }


def build_session_features(session_dir: Path, tick_size: float = 0.25) -> list[dict[str, Any]]:
    depth_path = session_dir / "depth_events.parquet"
    trades_path = session_dir / "trades.parquet"
    if not depth_path.exists():
        return []
    session_id = session_dir.name
    instrument = "unknown"
    meta = session_dir / "session_meta.json"
    if meta.exists():
        import json

        instrument = json.loads(meta.read_text(encoding="utf-8")).get("instrument", instrument)

    events: list[tuple[int, int, dict]] = []
    depth = pq.read_table(depth_path).to_pylist()
    for row in depth:
        events.append((int(row["ts_local_ms"]), int(row["local_seq"]), {"type": "depth_event", **row}))
    if trades_path.exists():
        for row in pq.read_table(trades_path).to_pylist():
            events.append(
                (int(row["ts_local_ms"]), int(row["local_seq"]), {"type": "market_data", **row})
            )
    events.sort(key=lambda x: (x[0], x[1]))

    book = OrderBook(tick_size=tick_size)
    fe = FeatureEngine(tick_size=tick_size)
    snapshots: list[dict[str, Any]] = []

    for _, seq, msg in events:
        ts_ms = int(msg.get("ts_local_ms") or 0)
        if msg["type"] == "depth_event":
            book.apply_depth(msg)
            snap = fe.on_book(book, ts_ms)
            snapshots.append(_row_from_snap(session_id, instrument, snap, seq))
        elif msg["type"] == "market_data":
            if str(msg.get("market_data_type", "")).lower() == "last":
                fe.on_trade(ts_ms, float(msg["price"]), int(msg["volume"]), book)
            snap = fe.on_book(book, ts_ms)
            snapshots.append(_row_from_snap(session_id, instrument, snap, seq))

    for i in range(len(snapshots)):
        if i + LABEL_HORIZON_EVENTS >= len(snapshots):
            break
        m0 = float(snapshots[i]["mid"])
        m1 = float(snapshots[i + LABEL_HORIZON_EVENTS]["mid"])
        if m0 <= 0:
            continue
        fwd_ticks = (m1 - m0) / tick_size
        snapshots[i]["fwd_return_ticks"] = fwd_ticks
        if fwd_ticks >= MIN_PROFIT_TICKS_DEFAULT:
            snapshots[i]["label"] = 1
        elif fwd_ticks <= -MIN_PROFIT_TICKS_DEFAULT:
            snapshots[i]["label"] = 0
        else:
            snapshots[i]["label"] = 0
    return snapshots


def write_features_parquet(session_dir: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    import pyarrow as pa
    import pyarrow.parquet as pq

    from l2brain.storage.parquet_writer import FEATURE_SCHEMA

    path = session_dir / "features.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=FEATURE_SCHEMA), path)


def build_all(data_dir: Path) -> int:
    sessions = data_dir / "sessions"
    if not sessions.exists():
        return 0
    total = 0
    for session_dir in sorted(sessions.iterdir()):
        if not session_dir.is_dir():
            continue
        rows = build_session_features(session_dir)
        write_features_parquet(session_dir, rows)
        total += len(rows)
    return total


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    n = build_all(args.data_dir)
    print(f"Built {n} labeled feature rows across sessions")
    return 0 if n > 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())