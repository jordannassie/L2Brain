import asyncio
import json
from pathlib import Path

import pytest

from l2brain.config import Settings
from l2brain.protocol.codec import decode_messages, encode_message
from l2brain.server.tcp_server import ClientSession, RecordingContext, ingest_worker
from l2brain.state import ServiceState


@pytest.mark.asyncio
async def test_heartbeat_ack(tmp_path: Path):
    settings = Settings(
        host="127.0.0.1",
        port=7878,
        data_dir=tmp_path,
        queue_maxsize=1000,
        parquet_flush_rows=50,
        parquet_flush_seconds=0.1,
    )
    state = ServiceState()
    recording = RecordingContext()
    recording.ingest_queue = None
    recording.state = state
    q: asyncio.Queue = asyncio.Queue(maxsize=1000)
    recording.ingest_queue = q
    worker = asyncio.create_task(ingest_worker(settings, state, q, recording))

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        session = ClientSession(settings, state, recording, q)
        await session.handle(reader, writer)

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    hello = {
        "type": "hello",
        "protocol_version": 1,
        "client": "test",
        "session_id": "hb-test",
        "instrument": "NQ",
        "contract": "NQ",
    }
    heartbeat = {"type": "heartbeat", "local_seq": 99, "ts_local_ms": 1}

    async with server:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        buf = bytearray()
        writer.write(encode_message(hello))
        await writer.drain()
        acked = False
        for _ in range(30):
            chunk = await asyncio.wait_for(reader.read(4096), timeout=2.0)
            buf.extend(chunk)
            msgs, buf = decode_messages(buf)
            for m in msgs:
                if m.get("type") == "hello_ack":
                    acked = True
                    assert m.get("model_status") == "no_model"
                    assert m.get("signal_state") == "none"
            if acked:
                break
        assert acked

        writer.write(encode_message(heartbeat))
        await writer.drain()
        got_hb = False
        for _ in range(30):
            chunk = await asyncio.wait_for(reader.read(4096), timeout=2.0)
            if not chunk:
                break
            buf.extend(chunk)
            msgs, buf = decode_messages(buf)
            for m in msgs:
                if m.get("type") == "heartbeat_ack":
                    got_hb = True
                    assert "depth_events" in m
            if got_hb:
                break
        assert got_hb

        writer.close()
        await writer.wait_closed()

    worker.cancel()
    with pytest.raises(asyncio.CancelledError):
        await worker