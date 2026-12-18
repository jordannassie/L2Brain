from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from l2brain.storage.session_catalog import (
    audit_data_dir,
    list_trainable_sessions,
    quarantine_session,
    validate_session_folder,
)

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


def test_quarantine_corrupt_legacy(tmp_path: Path):
    session = tmp_path / "sessions" / "bad1"
    session.mkdir(parents=True)
    (session / "depth_events.parquet").write_bytes(b"not-a-parquet-file")
    report = audit_data_dir(tmp_path)
    assert any(entry["session_id"] == "bad1" and not entry["valid"] for entry in report)
    assert not session.exists()
    qroot = tmp_path / "quarantine" / "sessions"
    assert any(p.name.startswith("bad1") for p in qroot.iterdir())


def test_trainable_valid_chunk_session(tmp_path: Path):
    session = tmp_path / "sessions" / "good"
    chunks = session / "chunks"
    chunks.mkdir(parents=True)
    good_depth = chunks / "depth_000000.parquet"
    row = {
        "session_id": "good",
        "local_seq": 1,
        "instrument": "NQ",
        "ts_exchange_ms": 1,
        "ts_local_ms": 1,
        "side": "Bid",
        "operation": "Add",
        "position": 0,
        "price": 1.0,
        "volume": 1,
        "market_data_type": "Bid",
        "best_bid": 1.0,
        "best_ask": 1.25,
        "ingest_ts_ms": 1,
    }
    pq.write_table(pa.Table.from_pylist([row], schema=DEPTH_SCHEMA), good_depth)
    (session / "manifest.json").write_text(
        '{"depth_chunks":["chunks/depth_000000.parquet"],"trade_chunks":[]}',
        encoding="utf-8",
    )
    valid, reason = validate_session_folder(session)
    assert valid, reason
    assert list_trainable_sessions(tmp_path) == [session]


def test_manual_quarantine_moves_data(tmp_path: Path):
    session = tmp_path / "sessions" / "moveme"
    session.mkdir(parents=True)
    (session / "session_meta.json").write_text("{}", encoding="utf-8")
    dest = quarantine_session(tmp_path, "moveme", "test")
    assert dest.exists()
    assert not session.exists()