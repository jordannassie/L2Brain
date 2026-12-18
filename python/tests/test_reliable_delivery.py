"""Forced TCP reset during recording: replay + dedup + Parquet row counts."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from l2brain.config import Settings
from l2brain.protocol.codec import decode_messages, encode_message
from l2brain.server.tcp_server import ClientSession, RecordingContext, drain_ingest_queue, ingest_worker
from l2brain.state import ServiceState

TOTAL = 100
TOTAL_DEPTH = 80
TOTAL_TRADE = 20


def _count_session_rows(session_dir: Path) -> tuple[int, int]:
    depth = 0
    trade = 0
    chunks = session_dir / "chunks"
    if not chunks.exists():
        return 0, 0
    for rel in sorted(chunks.glob("depth_*.parquet")):
        depth += pq.read_table(rel).num_rows
    for rel in sorted(chunks.glob("trade_*.parquet")):
        trade += pq.read_table(rel).num_rows
    return depth, trade


def _event_msg(seq: int) -> dict:
    if seq % 5 == 0:
        return {
            "type": "market_data",
            "local_seq": seq,
            "instrument": "NQ 03-26",
            "ts_exchange_ms": seq,
            "ts_local_ms": seq,
            "market_data_type": "Last",
            "price": 100.0,
            "volume": 1,
            "best_bid": 100.0,
            "best_ask": 100.25,
        }
    return {
        "type": "depth_event",
        "local_seq": seq,
        "instrument": "NQ 03-26",
        "ts_exchange_ms": seq,
        "ts_local_ms": seq,
        "side": "Bid",
        "operation": "Add",
        "position": 0,
        "price": 100.0,
        "volume": 1,
        "market_data_type": "Bid",
        "best_bid": 100.0,
        "best_ask": 100.25,
    }


async def _hello(
    writer: asyncio.StreamWriter,
    reader: asyncio.StreamReader,
    session_id: str,
    *,
    last_market_seq: int | None = None,
) -> None:
    hello = {
        "type": "hello",
        "protocol_version": 1,
        "client": "test",
        "session_id": session_id,
        "instrument": "NQ 03-26",
        "contract": "NQ",
    }
    if last_market_seq is not None and last_market_seq > 0:
        hello["last_market_seq"] = last_market_seq
    writer.write(encode_message(hello))
    await writer.drain()
    buf = bytearray()
    for _ in range(20):
        chunk = await asyncio.wait_for(reader.read(8192), timeout=3)
        buf.extend(chunk)
        msgs, buf = decode_messages(buf)
        if any(m.get("type") == "hello_ack" for m in msgs):
            return
    raise AssertionError("hello_ack timeout")


async def _send_range(writer: asyncio.StreamWriter, start: int, count: int) -> None:
    for i in range(count):
        writer.write(encode_message(_event_msg(start + i)))
        if i % 20 == 0:
            await writer.drain()
    await writer.drain()


async def _wait_received(state: ServiceState, minimum: int, timeout_s: float = 5.0) -> None:
    deadline = time.monotonic() + timeout_s
    while state.last_received_market_seq < minimum and time.monotonic() < deadline:
        await asyncio.sleep(0.02)


@pytest.mark.asyncio
async def test_forced_reset_reconnect_preserves_parquet_counts(tmp_path: Path):
    settings = Settings(
        host="127.0.0.1",
        port=7878,
        data_dir=tmp_path,
        queue_maxsize=50_000,
        parquet_flush_rows=25,
        parquet_flush_seconds=0.1,
    )
    state = ServiceState()
    recording = RecordingContext()
    q: asyncio.Queue = asyncio.Queue(maxsize=50_000)
    recording.ingest_queue = q
    recording.state = state
    worker = asyncio.create_task(ingest_worker(settings, state, q, recording))
    session_id = "reliable-reset"

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        recording.ingest_queue = q
        await ClientSession(settings, state, recording, q).handle(reader, writer)

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async with server:
        r1, w1 = await asyncio.open_connection("127.0.0.1", port)
        await _hello(w1, r1, session_id)
        await _send_range(w1, 1, 60)
        await _wait_received(state, 60)
        w1.close()
        await w1.wait_closed()

        resume = state.seq.last_seq or state.last_received_market_seq
        assert resume >= 60

        r2, w2 = await asyncio.open_connection("127.0.0.1", port)
        await _hello(w2, r2, session_id, last_market_seq=resume)
        await _send_range(w2, resume + 1, TOTAL - resume)
        await _wait_received(state, TOTAL)
        await drain_ingest_queue(q, timeout_s=15)
        if recording.parquet:
            recording.parquet.flush()
        w2.close()
        await w2.wait_closed()

    assert state.depth_events == TOTAL_DEPTH
    assert state.trade_events == TOTAL_TRADE
    session_dir = tmp_path / "sessions" / session_id
    d_rows, t_rows = _count_session_rows(session_dir)
    assert d_rows == TOTAL_DEPTH
    assert t_rows == TOTAL_TRADE

    worker.cancel()
    with pytest.raises(asyncio.CancelledError):
        await worker


@pytest.mark.asyncio
async def test_duplicate_market_event_suppressed(tmp_path: Path):
    settings = Settings(
        data_dir=tmp_path,
        queue_maxsize=10_000,
        parquet_flush_rows=50,
        parquet_flush_seconds=0.5,
    )
    state = ServiceState()
    recording = RecordingContext()
    q: asyncio.Queue = asyncio.Queue(maxsize=10_000)
    recording.ingest_queue = q
    recording.state = state
    worker = asyncio.create_task(ingest_worker(settings, state, q, recording))
    session_id = "reliable-dedup"

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        recording.ingest_queue = q
        await ClientSession(settings, state, recording, q).handle(reader, writer)

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async with server:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        await _hello(writer, reader, session_id)
        await _send_range(writer, 1, 20)
        await _wait_received(state, 20)
        await drain_ingest_queue(q, timeout_s=10)
        dup = _event_msg(21)
        writer.write(encode_message(dup))
        writer.write(encode_message(dup))
        await writer.drain()
        await _wait_received(state, 21)
        await drain_ingest_queue(q, timeout_s=10)
        if recording.parquet:
            recording.parquet.flush()
        writer.close()
        await writer.wait_closed()

    assert state.market_duplicates_suppressed >= 1
    assert state.depth_events + state.trade_events == 21

    worker.cancel()
    with pytest.raises(asyncio.CancelledError):
        await worker