import asyncio
import time
from pathlib import Path

import pytest

from l2brain.config import Settings
from l2brain.protocol.codec import decode_messages, encode_message
from l2brain.server.tcp_server import ClientSession, RecordingContext, drain_hub_ingest
from l2brain.server.test_stack import RecorderTestStack
from l2brain.state import ServiceState


@pytest.mark.asyncio
async def test_sustained_ingest_5k_eps(tmp_path: Path):
    """Synthetic load ~5k market events/s with reconnect and graceful shutdown."""
    settings = Settings(
        host="127.0.0.1",
        port=7878,
        data_dir=tmp_path,
        queue_maxsize=100_000,
        parquet_flush_rows=500,
        parquet_flush_seconds=0.25,
        recorder_only=True,
    )
    state = ServiceState()
    stack = RecorderTestStack(settings, state)

    async def run_burst(events: int, start_seq: int, session_id: str) -> None:
        hub = stack.hub
        recording = stack.recording

        async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            session = ClientSession(settings, state, recording)
            await session.handle(reader, writer)

        server = await asyncio.start_server(handler, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        async with server:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            hello = {
                "type": "hello",
                "protocol_version": 1,
                "client": "load",
                "session_id": session_id,
                "instrument": "NQ 03-26",
                "contract": "NQ",
                "last_market_seq": start_seq - 1 if start_seq > 1 else None,
            }
            if hello["last_market_seq"] is None:
                del hello["last_market_seq"]
            writer.write(encode_message(hello))
            await writer.drain()
            buf = bytearray()
            for _ in range(10):
                chunk = await asyncio.wait_for(reader.read(4096), timeout=2)
                buf.extend(chunk)
                msgs, buf = decode_messages(buf)
                if any(m.get("type") == "hello_ack" for m in msgs):
                    break

            t0 = time.perf_counter()
            for i in range(events):
                seq = start_seq + i
                if i % 2 == 0:
                    msg = {
                        "type": "depth_event",
                        "local_seq": seq,
                        "instrument": "NQ 03-26",
                        "ts_exchange_ms": 1,
                        "ts_local_ms": 1,
                        "side": "Bid",
                        "operation": "Add",
                        "position": 0,
                        "price": 100.0,
                        "volume": 1,
                        "market_data_type": "Bid",
                        "best_bid": 100.0,
                        "best_ask": 100.25,
                    }
                else:
                    msg = {
                        "type": "market_data",
                        "local_seq": seq,
                        "instrument": "NQ 03-26",
                        "ts_exchange_ms": 1,
                        "ts_local_ms": 1,
                        "market_data_type": "Last",
                        "price": 100.0,
                        "volume": 1,
                        "best_bid": 100.0,
                        "best_ask": 100.25,
                    }
                writer.write(encode_message(msg))
                if i % 500 == 0:
                    writer.write(encode_message({"type": "heartbeat", "ts_local_ms": 1}))
                if i % 250 == 0:
                    await writer.drain()
            await writer.drain()
            elapsed = time.perf_counter() - t0
            rate = events / elapsed
            assert rate > 1500, f"rate {rate:.0f} eps below floor"

            deadline = time.monotonic() + 30
            while (state.depth_events + state.trade_events) < events and time.monotonic() < deadline:
                await asyncio.sleep(0.05)
            await drain_hub_ingest(hub, timeout_s=20)
            writer.close()
            await writer.wait_closed()

    await run_burst(5000, 1, "load-1")
    assert state.depth_events + state.trade_events >= 5000
    assert state.data_integrity == "ok"

    last = state.seq.last_seq or 5000
    await run_burst(1000, last + 1, "load-1")
    assert state.data_integrity == "ok"

    await stack.close()