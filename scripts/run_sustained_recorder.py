#!/usr/bin/env python3
"""Long-running recorder soak (default 30 min @ 5k events/s).

Env:
  L2BRAIN_SOAK_SECONDS=1800
  L2BRAIN_SOAK_EPS=5000
  L2BRAIN_DATA_DIR=... (tmp if unset)
"""

from __future__ import annotations

import asyncio
import json
import os
import resource
import sys
import time
from pathlib import Path

import pyarrow.parquet as pq

_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT / "python"))

from l2brain.config import Settings
from l2brain.protocol.codec import decode_messages, encode_message
from l2brain.server.tcp_server import ClientSession, RecordingContext, drain_hub_ingest
from l2brain.server.test_stack import RecorderTestStack
from l2brain.state import ServiceState


def _event(seq: int) -> dict:
    if seq % 2 == 0:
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


def _verify_parquet(data_dir: Path, session_id: str, expected_events: int) -> dict:
    session_dir = data_dir / "sessions" / session_id
    chunks = session_dir / "chunks"
    seqs: list[int] = []
    rows = 0
    for path in sorted(chunks.glob("*.parquet")):
        table = pq.read_table(path)
        rows += table.num_rows
        if "local_seq" in table.column_names:
            seqs.extend(int(x) for x in table.column("local_seq").to_pylist())
    seqs.sort()
    unique = len(set(seqs)) == len(seqs)
    contiguous = seqs == list(range(1, len(seqs) + 1)) if seqs else False
    return {
        "rows": rows,
        "unique_seq": unique,
        "contiguous_from_1": contiguous,
        "expected_events": expected_events,
        "ok": rows == expected_events and unique and contiguous,
    }


async def main() -> int:
    soak_s = int(os.environ.get("L2BRAIN_SOAK_SECONDS", "1800"))
    target_eps = float(os.environ.get("L2BRAIN_SOAK_EPS", "5000"))
    data_dir = Path(os.environ.get("L2BRAIN_DATA_DIR", "/tmp/l2brain-soak")).resolve()
    data_dir.mkdir(parents=True, exist_ok=True)

    delay_ack = float(os.environ.get("L2BRAIN_SOAK_FLUSH_DELAY", "2.0"))
    settings = Settings(
        data_dir=data_dir,
        queue_maxsize=200_000,
        parquet_flush_rows=5_000,
        parquet_flush_seconds=delay_ack,
        recorder_only=True,
    )
    state = ServiceState()
    stack = RecorderTestStack(settings, state)
    session_id = f"soak-{int(time.time())}"
    seq = 1
    sent = 0
    reconnects = 0

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await ClientSession(settings, state, stack.recording).handle(reader, writer)

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async def connect(last_seq: int | None):
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        hello = {
            "type": "hello",
            "protocol_version": 1,
            "client": "soak",
            "session_id": session_id,
            "instrument": "NQ 03-26",
            "contract": "NQ",
        }
        if last_seq:
            hello["last_market_seq"] = last_seq
        writer.write(encode_message(hello))
        await writer.drain()
        buf = bytearray()
        for _ in range(10):
            chunk = await reader.read(4096)
            buf.extend(chunk)
            msgs, buf = decode_messages(buf)
            if any(m.get("type") == "hello_ack" for m in msgs):
                break
        return reader, writer

    t0 = time.perf_counter()
    end = t0 + soak_s
    last_seq_ack = 0
    reader, writer = await connect(None)
    next_reconnect = t0 + 120

    async with server:
        while time.perf_counter() < end:
            batch_start = time.perf_counter()
            batch_target = max(1, int(target_eps * 0.05))
            for _ in range(batch_target):
                writer.write(encode_message(_event(seq)))
                seq += 1
                sent += 1
            await writer.drain()
            elapsed = time.perf_counter() - batch_start
            sleep_for = max(0, (batch_target / target_eps) - elapsed)
            if sleep_for:
                await asyncio.sleep(sleep_for)

            if time.perf_counter() >= next_reconnect:
                writer.close()
                await writer.wait_closed()
                reconnects += 1
                last_seq_ack = state.last_durable_market_seq or state.seq.last_seq or 0
                reader, writer = await connect(last_seq_ack or None)
                next_reconnect = time.perf_counter() + 120

            if sent % 50_000 == 0:
                rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                print(
                    json.dumps(
                        {
                            "sent": sent,
                            "eps_avg": sent / (time.perf_counter() - t0),
                            "rss_kb": rss,
                            "queue": stack.hub.ingest_queue.qsize(),
                            "durable_seq": state.last_durable_market_seq,
                        }
                    ),
                    flush=True,
                )

        writer.close()
        await writer.wait_closed()
        await drain_hub_ingest(stack.hub, timeout_s=120)
        await stack.drain(timeout_s=60)

    await stack.close()
    wall = time.perf_counter() - t0
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    verify = _verify_parquet(data_dir, session_id, sent)
    report = {
        "duration_s": wall,
        "events_sent": sent,
        "avg_eps": sent / wall,
        "reconnects": reconnects,
        "rss_kb": rss,
        "queue_left": stack.hub.ingest_queue.qsize(),
        "parquet": verify,
        "integrity": state.data_integrity,
        "passed": verify["ok"] and state.data_integrity in ("ok", "idle") and stack.hub.ingest_queue.qsize() == 0,
    }
    out = data_dir / "soak_report.json"
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))