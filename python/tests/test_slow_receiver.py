"""Python-side soak receivers: slow, disconnected, and saturated queues.

Validates the brain tolerates NT8-style fire-and-forget clients without requiring
the client to block (NT8 freeze is fixed in L2Brain.cs producer isolation).
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest

from l2brain.config import Settings
from l2brain.protocol.codec import decode_messages, encode_message
from l2brain.server.tcp_server import ClientSession
from l2brain.server.test_stack import RecorderTestStack
from l2brain.state import ServiceState


def _depth(seq: int) -> dict:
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


@pytest.mark.asyncio
async def test_slow_receiver_drains_without_deadlock(tmp_path: Path):
    settings = Settings(data_dir=tmp_path, queue_maxsize=5_000, recorder_only=True)
    state = ServiceState()
    stack = RecorderTestStack(settings, state)

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await ClientSession(settings, state, stack.recording).handle(reader, writer)

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async with server:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        hello = {
            "type": "hello",
            "protocol_version": 1,
            "client": "slow-test",
            "session_id": "slow-1",
            "instrument": "NQ 03-26",
            "contract": "NQ",
        }
        writer.write(encode_message(hello))
        await writer.drain()
        buf = bytearray()
        for _ in range(10):
            buf.extend(await reader.read(4096))
            msgs, buf = decode_messages(buf)
            if any(m.get("type") == "hello_ack" for m in msgs):
                break

        for seq in range(1, 2001):
            writer.write(encode_message(_depth(seq)))
            if seq % 100 == 0:
                await writer.drain()
                await asyncio.sleep(0.02)
        await writer.drain()
        await stack.drain(timeout_s=30)
        writer.close()
        await writer.wait_closed()

    assert state.depth_events >= 2000
    assert state.dropped_events == 0
    await stack.close()


@pytest.mark.asyncio
async def test_disconnected_mid_stream_marks_drop_or_idle(tmp_path: Path):
    settings = Settings(data_dir=tmp_path, queue_maxsize=2_000, recorder_only=True)
    state = ServiceState()
    stack = RecorderTestStack(settings, state)

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await ClientSession(settings, state, stack.recording).handle(reader, writer)

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async with server:
        _reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(
            encode_message(
                {
                    "type": "hello",
                    "protocol_version": 1,
                    "client": "dc",
                    "session_id": "dc-1",
                    "instrument": "NQ",
                    "contract": "NQ",
                }
            )
        )
        await writer.drain()
        for seq in range(1, 51):
            writer.write(encode_message(_depth(seq)))
        await writer.drain()
        writer.close()
        await writer.wait_closed()
        await asyncio.sleep(0.3)

    await stack.drain(timeout_s=10)
    assert state.depth_events >= 10
    await stack.close()


@pytest.mark.asyncio
async def test_overloaded_server_counts_drops(tmp_path: Path):
    settings = Settings(
        data_dir=tmp_path,
        queue_maxsize=32,
        parquet_flush_rows=10_000,
        parquet_flush_seconds=60.0,
        recorder_only=True,
    )
    state = ServiceState()
    stack = RecorderTestStack(settings, state, start_flush=False)

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await ClientSession(settings, state, stack.recording).handle(reader, writer)

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async with server:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(
            encode_message(
                {
                    "type": "hello",
                    "protocol_version": 1,
                    "client": "flood",
                    "session_id": "flood-1",
                    "instrument": "NQ",
                    "contract": "NQ",
                }
            )
        )
        await writer.drain()
        buf = bytearray()
        for _ in range(10):
            buf.extend(await reader.read(4096))
            msgs, buf = decode_messages(buf)
            if any(m.get("type") == "hello_ack" for m in msgs):
                break
        for seq in range(1, 500):
            writer.write(encode_message(_depth(seq)))
        await writer.drain()
        await asyncio.sleep(0.1)
        writer.close()
        await writer.wait_closed()

    sess = stack.hub.sessions.get("flood-1")
    assert sess is not None
    assert sess.dropped_events > 0 or state.dropped_events > 0
    await stack.close()