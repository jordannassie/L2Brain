"""Reconnect without gaps when ingest catches up before hello resume."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from l2brain.config import Settings
from l2brain.protocol.codec import decode_messages, encode_message
from l2brain.server.tcp_server import ClientSession
from l2brain.server.test_stack import RecorderTestStack
from l2brain.state import ServiceState


def _evt(seq: int) -> dict:
    return {
        "type": "depth_event",
        "local_seq": seq,
        "instrument": "NQ 03-26",
        "ts_exchange_ms": seq,
        "ts_local_ms": seq,
        "side": "Bid",
        "operation": "Add",
        "position": 0,
        "price": 1.0,
        "volume": 1,
        "market_data_type": "Bid",
        "best_bid": 1.0,
        "best_ask": 1.25,
    }


@pytest.mark.asyncio
async def test_reconnect_resume_no_gaps(tmp_path: Path):
    settings = Settings(
        data_dir=tmp_path,
        queue_maxsize=100_000,
        parquet_flush_rows=100,
        parquet_flush_seconds=0.1,
        recorder_only=True,
    )
    state = ServiceState()
    stack = RecorderTestStack(settings, state)
    sid = "rc-1"
    total = 500

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await ClientSession(settings, state, stack.recording).handle(reader, writer)

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async def hello(writer, reader, resume: int | None) -> None:
        h = {
            "type": "hello",
            "protocol_version": 1,
            "client": "t",
            "session_id": sid,
            "instrument": "NQ 03-26",
            "contract": "NQ",
        }
        if resume:
            h["last_market_seq"] = resume
        writer.write(encode_message(h))
        await writer.drain()
        buf = bytearray()
        for _ in range(20):
            chunk = await asyncio.wait_for(reader.read(8192), timeout=5)
            if not chunk:
                break
            buf.extend(chunk)
            msgs, buf = decode_messages(buf)
            if any(m.get("type") == "hello_ack" for m in msgs):
                return
        raise AssertionError("hello_ack timeout")

    async with server:
        r1, w1 = await asyncio.open_connection("127.0.0.1", port)
        await hello(w1, r1, None)
        for s in range(1, 251):
            w1.write(encode_message(_evt(s)))
        await w1.drain()
        deadline = time.monotonic() + 30
        while (state.seq.last_seq or 0) < 250 and time.monotonic() < deadline:
            await asyncio.sleep(0.02)
        resume = state.seq.last_seq
        w1.close()
        await w1.wait_closed()
        await asyncio.sleep(0.1)

        r2, w2 = await asyncio.open_connection("127.0.0.1", port)
        await hello(w2, r2, resume)
        for s in range(251, total + 1):
            w2.write(encode_message(_evt(s)))
        await w2.drain()
        deadline = time.monotonic() + 30
        while (state.seq.last_seq or 0) < total and time.monotonic() < deadline:
            await asyncio.sleep(0.02)
        await stack.drain(timeout_s=30)
        w2.close()
        await w2.wait_closed()

    assert state.seq.gap_count == 0
    rows = sum(
        pq.read_table(p).num_rows
        for p in (tmp_path / "sessions" / sid / "chunks").glob("depth_*.parquet")
    )
    assert rows == total
    await stack.close()