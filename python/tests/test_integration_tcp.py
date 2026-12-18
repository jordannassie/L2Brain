import asyncio
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from l2brain.config import Settings
from l2brain.protocol.codec import encode_message
from l2brain.server.tcp_server import ClientSession
from l2brain.server.test_stack import RecorderTestStack
from l2brain.state import ServiceState


@pytest.fixture
def fixture_messages():
    root = Path(__file__).resolve().parents[2]
    path = root / "fixtures" / "synthetic_session.jsonl"
    lines = path.read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines if line.strip() and not line.strip().startswith("#")]


@pytest.mark.asyncio
async def test_tcp_ingest_fixture(tmp_path: Path, fixture_messages: list):
    settings = Settings(
        host="127.0.0.1",
        port=7878,
        data_dir=tmp_path,
        queue_maxsize=10_000,
        parquet_flush_rows=1,
        parquet_flush_seconds=0.1,
        recorder_only=True,
    )
    state = ServiceState()
    stack = RecorderTestStack(settings, state)

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        session = ClientSession(settings, state, stack.recording)
        await session.handle(reader, writer)

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async with server:
        _reader, writer = await asyncio.open_connection("127.0.0.1", port)
        for msg in fixture_messages:
            writer.write(encode_message(msg))
            await writer.drain()
        await stack.drain(timeout_s=5)
        writer.close()
        await writer.wait_closed()

    await stack.close()

    assert state.depth_events >= 2
    assert state.trade_events >= 1
    chunks = list((tmp_path / "sessions" / "test-session-001" / "chunks").glob("depth_*.parquet"))
    assert chunks
    total_rows = sum(pq.read_table(p).num_rows for p in chunks)
    assert total_rows >= 2
    assert state.depth_events_committed >= 2