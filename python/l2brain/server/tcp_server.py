from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any

from l2brain.config import Settings
from l2brain.protocol.codec import decode_messages, encode_message
from l2brain.protocol.messages import MessageType, validate_message
from l2brain.state import ServiceState
from l2brain.storage.parquet_writer import ParquetSessionWriter

logger = logging.getLogger(__name__)


@dataclass
class RecordingContext:
    parquet: ParquetSessionWriter | None = None
    stream_writer: asyncio.StreamWriter | None = None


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
            await self._send(
                writer,
                {
                    "type": MessageType.HELLO_ACK,
                    "protocol_version": self.settings.supported_protocol_version,
                    "session_id": self.state.session_id,
                },
            )
            return

        if msg_type == MessageType.STATS_REQUEST:
            await self._send(
                writer,
                {
                    "type": MessageType.STATS,
                    "depth_events": self.state.depth_events,
                    "trade_events": self.state.trade_events,
                    "integrity": self.state.data_integrity,
                },
            )
            return

        try:
            self.ingest_queue.put_nowait(msg)
        except asyncio.QueueFull:
            self.state.dropped_events += 1

    async def _send(self, writer: asyncio.StreamWriter, payload: dict[str, Any]) -> None:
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
            elif msg_type == MessageType.HEARTBEAT:
                state.heartbeats += 1
            elif msg_type == MessageType.GAP_EVENT:
                state.last_integrity_note = "client_reported_gap"
            state.tick_rate()
        finally:
            ingest_queue.task_done()


async def run_server(settings: Settings, state: ServiceState) -> None:
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    ingest_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=settings.queue_maxsize)
    recording = RecordingContext()

    asyncio.create_task(ingest_worker(state, ingest_queue, recording))

    async def on_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        session = ClientSession(settings, state, recording, ingest_queue)
        await session.handle(reader, writer)

    server = await asyncio.start_server(on_client, settings.host, settings.port)
    addrs = ", ".join(str(sock.getsockname()) for sock in server.sockets or [])
    logger.info("L2Brain listening on %s", addrs)

    async with server:
        await server.serve_forever()