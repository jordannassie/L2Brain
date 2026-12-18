import asyncio
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from l2brain.config import Settings
from l2brain.protocol.codec import encode_message
from l2brain.engine.pipeline import MarketPipeline
from l2brain.server.tcp_server import ClientSession, RecordingContext, ingest_worker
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
    )
    state = ServiceState()
    recording = RecordingContext()
    recording.ingest_queue = None  # set below
    recording.state = state
    recording.pipeline = MarketPipeline(tmp_path, state)
    q: asyncio.Queue = asyncio.Queue(maxsize=10_000)
    recording.ingest_queue = q
    worker = asyncio.create_task(ingest_worker(settings, state, q, recording))

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        session = ClientSession(settings, state, recording, q)
        await session.handle(reader, writer)

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async with server:
        _reader, writer = await asyncio.open_connection("127.0.0.1", port)
        for msg in fixture_messages:
            writer.write(encode_message(msg))
            await writer.drain()
        await asyncio.sleep(0.5)
        if recording.parquet:
            recording.parquet.close()
        writer.close()
        await writer.wait_closed()

    worker.cancel()
    with pytest.raises(asyncio.CancelledError):
        await worker

    assert state.depth_events >= 2
    assert state.trade_events >= 1
    chunks = list((tmp_path / "sessions" / "test-session-001" / "chunks").glob("depth_*.parquet"))
    assert chunks
    total_rows = sum(pq.read_table(p).num_rows for p in chunks)
    assert total_rows >= 2
    assert state.depth_events_committed >= 2