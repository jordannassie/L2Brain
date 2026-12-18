from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Any

from l2brain.config import Settings
from l2brain.protocol.codec import decode_messages, encode_message
from l2brain.protocol.messages import MessageType, validate_message
from l2brain.protocol.status_payload import heartbeat_ack, status_payload, status_push
from l2brain.state import ServiceState
from l2brain.storage.parquet_writer import ParquetSessionWriter

logger = logging.getLogger(__name__)

SERVER_HEARTBEAT_INTERVAL_S = 2.0


@dataclass
class RecordingContext:
    parquet: ParquetSessionWriter | None = None
    stream_writer: asyncio.StreamWriter | None = None
    send_lock: asyncio.Lock | None = None


class ClientSession:
    def __init__(
        self,
        settings: Settings,
        state: ServiceState,
        recording: RecordingContext,
        ingest_queue: asyncio.Queue[dict[str, Any]],
    ) -> None:
        self.settings = settings
        self.state = state
        self.recording = recording
        self.ingest_queue = ingest_queue
        self.buffer = bytearray()

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        addr = writer.get_extra_info("peername")
        addr_s = f"{addr[0]}:{addr[1]}" if addr else "unknown"
        self.state.on_connect(addr_s)
        self.recording.stream_writer = writer
        if self.recording.send_lock is None:
            self.recording.send_lock = asyncio.Lock()
        try:
            while True:
                chunk = await reader.read(65536)
                if not chunk:
                    break
                self.buffer.extend(chunk)
                messages, self.buffer = decode_messages(self.buffer)
                for msg in messages:
                    await self._dispatch_incoming(msg, writer)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("client session error")
        finally:
            await self._send_session_end(writer)
            if self.recording.parquet:
                self.recording.parquet.close()
                self.recording.parquet = None
            self.recording.stream_writer = None
            self.state.on_disconnect()
            writer.close()
            await writer.wait_closed()

    async def _dispatch_incoming(self, msg: dict[str, Any], writer: asyncio.StreamWriter) -> None:
        msg_type = msg.get("type")
        if msg_type == MessageType.HELLO:
            err = validate_message(msg, supported_version=self.settings.supported_protocol_version)
            if err:
                await self._send(writer, {"type": MessageType.ERROR, "message": err})
                return
            self.state.session_id = str(msg["session_id"])
            self.state.instrument = str(msg["instrument"])
            self.state.contract = str(msg.get("contract", ""))
            self.recording.parquet = ParquetSessionWriter(
                self.settings.data_dir,
                self.state.session_id,
                self.settings.parquet_flush_rows,
                self.settings.parquet_flush_seconds,
            )
            self.recording.parquet.write_session_meta(msg)
            ack = status_payload(self.state, message_type=MessageType.HELLO_ACK)
            ack["protocol_version"] = self.settings.supported_protocol_version
            ack["session_id"] = self.state.session_id
            await self._send(writer, ack)
            return

        if msg_type == MessageType.HEARTBEAT:
            self.state.heartbeats += 1
            await self._send(writer, heartbeat_ack(self.state))
            return

        if msg_type == MessageType.STATS_REQUEST:
            await self._send(writer, status_payload(self.state, message_type=MessageType.STATS))
            return

        try:
            self.ingest_queue.put_nowait(msg)
        except asyncio.QueueFull:
            self.state.dropped_events += 1

    async def _send_session_end(self, writer: asyncio.StreamWriter) -> None:
        try:
            if self.recording.parquet:
                self.recording.parquet.flush()
            await self._send(
                writer,
                {
                    "type": MessageType.SESSION_END,
                    "server_ts_ms": int(time.time() * 1000),
                    "flushed": True,
                },
            )
        except Exception:
            logger.debug("session_end not delivered", exc_info=True)

    async def _send(self, writer: asyncio.StreamWriter, payload: dict[str, Any]) -> None:
        lock = self.recording.send_lock
        if lock:
            async with lock:
                writer.write(encode_message(payload))
                await writer.drain()
        else:
            writer.write(encode_message(payload))
            await writer.drain()


async def ingest_worker(
    state: ServiceState,
    ingest_queue: asyncio.Queue[dict[str, Any]],
    recording: RecordingContext,
) -> None:
    while True:
        msg = await ingest_queue.get()
        try:
            msg_type = msg.get("type")
            seq = msg.get("local_seq")
            if seq is not None:
                note = state.seq.observe(int(seq))
                if note and note != "duplicate_seq":
                    state.last_integrity_note = note

            pw = recording.parquet
            if msg_type == MessageType.DEPTH_EVENT:
                state.depth_events += 1
                if pw:
                    pw.append_depth(msg)
                    state.storage_bytes = pw.storage_bytes()
            elif msg_type == MessageType.MARKET_DATA:
                state.trade_events += 1
                if pw:
                    pw.append_trade(msg)
                    state.storage_bytes = pw.storage_bytes()
            elif msg_type == MessageType.CONNECTION_EVENT:
                state.connection_events += 1
            elif msg_type == MessageType.GAP_EVENT:
                state.last_integrity_note = "client_reported_gap"
            state.tick_rate()
        finally:
            ingest_queue.task_done()


async def server_push_loop(state: ServiceState, recording: RecordingContext, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=SERVER_HEARTBEAT_INTERVAL_S)
            break
        except asyncio.TimeoutError:
            pass
        writer = recording.stream_writer
        lock = recording.send_lock
        if writer is None or writer.is_closing() or lock is None:
            continue
        try:
            async with lock:
                writer.write(encode_message(status_push(state)))
                await writer.drain()
        except Exception:
            logger.debug("status_push failed", exc_info=True)


async def drain_ingest_queue(ingest_queue: asyncio.Queue[dict[str, Any]], timeout_s: float = 10.0) -> None:
    deadline = time.monotonic() + timeout_s
    while ingest_queue.qsize() > 0 and time.monotonic() < deadline:
        await asyncio.sleep(0.05)
    try:
        await asyncio.wait_for(ingest_queue.join(), timeout=max(0.1, deadline - time.monotonic()))
    except asyncio.TimeoutError:
        logger.warning("ingest queue drain timeout with %s items left", ingest_queue.qsize())


async def run_server(settings: Settings, state: ServiceState, stop: asyncio.Event | None = None) -> None:
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    stop = stop or asyncio.Event()
    ingest_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=settings.queue_maxsize)
    recording = RecordingContext(send_lock=asyncio.Lock())

    ingest_task = asyncio.create_task(ingest_worker(state, ingest_queue, recording))
    push_task = asyncio.create_task(server_push_loop(state, recording, stop))

    async def on_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        session = ClientSession(settings, state, recording, ingest_queue)
        await session.handle(reader, writer)

    server = await asyncio.start_server(on_client, settings.host, settings.port)
    addrs = ", ".join(str(sock.getsockname()) for sock in server.sockets or [])
    logger.info("L2Brain listening on %s", addrs)

    serve_task = asyncio.create_task(server.serve_forever())
    try:
        await stop.wait()
    finally:
        server.close()
        await server.wait_closed()
        serve_task.cancel()
        try:
            await serve_task
        except asyncio.CancelledError:
            pass
        if recording.parquet:
            recording.parquet.close()
            recording.parquet = None
        await drain_ingest_queue(ingest_queue)
        push_task.cancel()
        ingest_task.cancel()
        for task in (push_task, ingest_task):
            try:
                await task
            except asyncio.CancelledError:
                pass