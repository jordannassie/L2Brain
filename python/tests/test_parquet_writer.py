import json
from pathlib import Path

import pyarrow.parquet as pq

from l2brain.storage.parquet_writer import ParquetSessionWriter
from l2brain.storage.session_catalog import validate_session_folder


def test_parquet_chunk_roundtrip(tmp_path: Path):
    w = ParquetSessionWriter(tmp_path, "sess-1", flush_rows=1, flush_seconds=0.01)
    w.write_session_meta(
        {
            "instrument": "NQ",
            "contract": "NQ MAR26",
            "client": "test",
            "protocol_version": 1,
        }
    )
    w.append_depth(
        {
            "local_seq": 1,
            "instrument": "NQ",
            "ts_exchange_ms": 1,
            "ts_local_ms": 2,
            "side": "Bid",
            "operation": "Add",
            "position": 0,
            "price": 100.0,
            "volume": 5,
            "market_data_type": "Bid",
            "best_bid": 100.0,
            "best_ask": 100.25,
        }
    )
    w.append_trade(
        {
            "local_seq": 2,
            "instrument": "NQ",
            "ts_exchange_ms": 3,
            "ts_local_ms": 4,
            "market_data_type": "Last",
            "price": 100.25,
            "volume": 1,
            "best_bid": 100.0,
            "best_ask": 100.25,
        }
    )
    w.close()
    session = tmp_path / "sessions" / "sess-1"
    depth_chunks = list((session / "chunks").glob("depth_*.parquet"))
    trade_chunks = list((session / "chunks").glob("trade_*.parquet"))
    assert len(depth_chunks) == 1
    assert len(trade_chunks) == 1
    assert pq.read_table(depth_chunks[0]).num_rows == 1
    assert pq.read_table(trade_chunks[0]).num_rows == 1
    valid, reason = validate_session_folder(session)
    assert valid, reason
    meta = json.loads((session / "session_meta.json").read_text())
    assert meta["instrument"] == "NQ"
    assert w.depth_events_committed == 1
    assert w.trade_events_committed == 1