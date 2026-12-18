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
from l2brain.server.tcp_server import ClientSession, drain_hub_ingest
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
    depth_rows = 0
    trade_rows = 0
    for path in sorted(chunks.glob("depth_*.parquet")):
        table = pq.read_table(path)
        depth_rows += table.num_rows
        seqs.extend(int(x) for x in table.column("local_seq").to_pylist())
    for path in sorted(chunks.glob("trade_*.parquet")):
        table = pq.read_table(path)
        trade_rows += table.num_rows
        seqs.extend(int(x) for x in table.column("local_seq").to_pylist())
    rows = depth_rows + trade_rows
    seqs.sort()
    unique = len(set(seqs)) == len(seqs)
    contiguous = seqs == list(range(1, expected_events + 1)) if seqs else False
    return {
        "rows": rows,
        "depth_rows": depth_rows,
        "trade_rows": trade_rows,
        "unique_seq": unique,
        "contiguous_from_1": contiguous,
        "max_seq": max(seqs) if seqs else 0,
        "expected_events": expected_events,
        "ok": rows == expected_events and unique and contiguous and (not seqs or seqs[-1] == expected_events),
    }


async def _wait_ingest_through(
    stack: RecorderTestStack,
    state: ServiceState,
    *,
    through_seq: int,
    timeout_s: float = 90.0,
) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        await asyncio.sleep(0.02)
        if stack.hub.ingest_queue.qsize() == 0:
            last = state.seq.last_seq or 0
            if last >= through_seq:
                return
    raise TimeoutError(f"ingest did not reach seq {through_seq} (last={state.seq.last_seq})")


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

    async def connect(last_seq: int | None) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        hello = {
            "type": "hello",
            "protocol_version": 1,
            "client": "soak",
            "session_id": session_id,
            "instrument": "NQ 03-26",
            "contract": "NQ",
        }
        if last_seq is not None and last_seq > 0:
            hello["last_market_seq"] = last_seq
        writer.write(encode_message(hello))
        await writer.drain()
        buf = bytearray()
        for _ in range(20):
            chunk = await asyncio.wait_for(reader.read(8192), timeout=5)
            if not chunk:
                break
            buf.extend(chunk)
            msgs, buf = decode_messages(buf)
            for m in msgs:
                if m.get("type") == "hello_ack":
                    return reader, writer
        raise RuntimeError("hello_ack timeout")

    t0 = time.perf_counter()
    end = t0 + soak_s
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

            if time.monotonic() >= next_reconnect:
                through = sent - 1
                await writer.drain()
                try:
                    await _wait_ingest_through(stack, state, through_seq=through, timeout_s=120)
                except TimeoutError:
                    await drain_hub_ingest(stack.hub, timeout_s=30)
                resume = state.seq.last_seq or 0
                writer.close()
                await writer.wait_closed()
                reconnects += 1
                await asyncio.sleep(0.1)
                reader, writer = await connect(resume if resume > 0 else None)
                next_reconnect = time.monotonic() + 120

            if sent % 50_000 == 0:
                rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                print(
                    json.dumps(
                        {
                            "sent": sent,
                            "eps_avg": sent / (time.perf_counter() - t0),
                            "rss_kb": rss,
                            "queue": stack.hub.ingest_queue.qsize(),
                            "last_seq": state.seq.last_seq,
                            "durable_seq": state.last_durable_market_seq,
                        }
                    ),
                    flush=True,
                )

        await writer.drain()
        try:
            await _wait_ingest_through(stack, state, through_seq=sent - 1, timeout_s=180)
        except TimeoutError:
            pass
        writer.close()
        await writer.wait_closed()
        await drain_hub_ingest(stack.hub, timeout_s=180)
        await stack.drain(timeout_s=120)

    await stack.close()
    wall = time.perf_counter() - t0
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    verify = _verify_parquet(data_dir, session_id, sent)
    sess = stack.hub.sessions.get(session_id)
    depth_ingest = state.depth_events
    trade_ingest = state.trade_events
    report = {
        "duration_s": wall,
        "events_sent": sent,
        "avg_eps": sent / wall,
        "reconnects": reconnects,
        "rss_kb": rss,
        "queue_left": stack.hub.ingest_queue.qsize(),
        "depth_events": depth_ingest,
        "trade_events": trade_ingest,
        "parquet": verify,
        "integrity": state.data_integrity,
        "session_gaps": sess.seq.gap_count if sess else 0,
        "duplicates_suppressed": sess.market_duplicates_suppressed if sess else 0,
        "passed": (
            verify["ok"]
            and state.data_integrity == "ok"
            and stack.hub.ingest_queue.qsize() == 0
            and (sess is None or sess.seq.gap_count == 0)
        ),
    }
    out = data_dir / "soak_report.json"
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))