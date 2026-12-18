from __future__ import annotations

import asyncio
import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from l2brain.config import Settings
from l2brain.engine.pipeline import MarketPipeline
from l2brain.protocol.codec import decode_messages, encode_message
from l2brain.protocol.messages import MessageType, validate_message
from l2brain.protocol.status_payload import heartbeat_ack, status_payload, status_push
from l2brain.state import ServiceState
from l2brain.storage.atomic_io import ParquetIOError
from l2brain.storage.integrity import uses_market_seq
from l2brain.storage.parquet_writer import ParquetSessionWriter
from l2brain.storage.session_catalog import audit_data_dir, quarantine_session

logger = logging.getLogger(__name__)

SERVER_HEARTBEAT_INTERVAL_S = 2.0


@dataclass
class RecordingContext:
    stream_writer: asyncio.StreamWriter | None = None
    send_lock: asyncio.Lock | None = None
    pipeline: MarketPipeline | None = None
    parquet: ParquetSessionWriter | None = None
    owner_connection_id: str | None = None
    ingest_queue: asyncio.Queue[dict[str, Any]] | None = None
    state: ServiceState | None = None


@dataclass
class ClientSession:
    settings: Settings
    state: ServiceState
    recording: RecordingContext
    ingest_queue: asyncio.Queue[dict[str, Any]]
    connection_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    buffer: bytearray = field(default_factory=bytearray)
    owned_parquet: ParquetSessionWriter | None = None
    _superseded: bool = False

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
                    if self._superseded:
                        break
                    if (
                        self.recording.owner_connection_id is not None
                        and self.recording.owner_connection_id != self.connection_id
                        and msg.get("type") != MessageType.HELLO
                    ):
                        self._superseded = True
                        break
                    await self._dispatch_incoming(msg, writer)
                if self._superseded:
                    break
        except asyncio.CancelledError:
            raise
        except ConnectionResetError:
            logger.info("connection reset %s", addr_s)
        except Exception:
            logger.exception("client session error")
        finally:
            await self._shutdown_connection(writer)

    async def _shutdown_connection(self, writer: asyncio.StreamWriter) -> None:
        """Flush ingest and Parquet for this connection only if it still owns the recorder."""
        if self.recording.ingest_queue:
            await drain_ingest_queue(self.recording.ingest_queue, timeout_s=10.0)
        if self.recording.owner_connection_id == self.connection_id and self.owned_parquet:
            try:
                self.owned_parquet.flush()
                self.owned_parquet.close()
            except Exception:
                logger.exception("parquet close on disconnect")
            if self.recording.parquet is self.owned_parquet:
                self.recording.parquet = None
                self.recording.owner_connection_id = None
        elif self.owned_parquet and self.recording.parquet is not self.owned_parquet:
            try:
                self.owned_parquet.close()
            except Exception:
                pass

        if self.recording.stream_writer is writer:
            self.recording.stream_writer = None
        try:
            await self._send_session_end(writer)
        except Exception:
            logger.debug("session_end skipped", exc_info=True)
        self.state.on_disconnect()
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass

    async def _dispatch_incoming(self, msg: dict[str, Any], writer: asyncio.StreamWriter) -> None:
        msg_type = msg.get("type")
        if msg_type == MessageType.HELLO:
            await self._handle_hello(msg, writer)
            return

        if msg_type == MessageType.USER_ACTION:
            if self.recording.pipeline:
                self.recording.pipeline.handle_user_action(msg)
            _sync_queue_stats(self.recording)
            await self._send(writer, status_payload(self.state, message_type=MessageType.STATS))
            return

        if msg_type == MessageType.HEARTBEAT:
            self.state.heartbeats += 1
            if msg.get("client_dropped_events") is not None:
                self.state.client_dropped_events = int(msg["client_dropped_events"])
            _sync_queue_stats(self.recording)
            await self._send(writer, heartbeat_ack(self.state))
            return

        if msg_type == MessageType.STATS_REQUEST:
            _sync_queue_stats(self.recording)
            await self._send(writer, status_payload(self.state, message_type=MessageType.STATS))
            return

        try:
            self.ingest_queue.put_nowait(msg)
        except asyncio.QueueFull:
            self.state.dropped_events += 1
            self.state.last_integrity_note = "queue_overflow"
            return

        seq = msg.get("local_seq")
        if seq is not None and uses_market_seq(str(msg_type)):
            self.state.last_received_market_seq = max(
                self.state.last_received_market_seq,
                int(seq),
            )

    async def _handle_hello(self, msg: dict[str, Any], writer: asyncio.StreamWriter) -> None:
        err = validate_message(msg, supported_version=self.settings.supported_protocol_version)
        if err:
            await self._send(writer, {"type": MessageType.ERROR, "message": err})
            return

        # Supersede older TCP connection without closing the new recorder.
        prev_owner = self.recording.owner_connection_id
        if prev_owner and prev_owner != self.connection_id:
            logger.info("new hello supersedes connection %s", prev_owner)

        self.state.session_id = str(msg["session_id"])
        self.state.instrument = str(msg["instrument"])
        self.state.contract = str(msg.get("contract", ""))
        self.state.storage_error = None

        last_seq = msg.get("last_market_seq")
        self.state.reset_market_seq(
            last_seq=int(last_seq) if last_seq is not None else None,
        )

        session_id = self.state.session_id
        existing = self.recording.parquet
        if (
            existing is not None
            and existing.session_id == session_id
            and not existing.is_closed
        ):
            self.owned_parquet = existing
            self.recording.owner_connection_id = self.connection_id
            self.owned_parquet.write_session_meta(msg)
            _sync_parquet_counters(self.state, self.owned_parquet)
        else:
            try:
                self.owned_parquet = ParquetSessionWriter(
                    self.settings.data_dir,
                    session_id,
                    self.settings.parquet_flush_rows,
                    self.settings.parquet_flush_seconds,
                )
                self.owned_parquet.write_session_meta(msg)
                self.recording.parquet = self.owned_parquet
                self.recording.owner_connection_id = self.connection_id
                _sync_parquet_counters(self.state, self.owned_parquet)
            except ParquetIOError as exc:
                self.state.storage_error = str(exc)
                await self._send(
                    writer,
                    {"type": MessageType.ERROR, "message": f"storage_init_failed:{exc}"},
                )
                return

        if self.recording.pipeline is None:
            self.recording.pipeline = MarketPipeline(self.settings.data_dir, self.state)
        self.recording.pipeline.set_instrument(self.state.instrument)

        ack = status_payload(self.state, message_type=MessageType.HELLO_ACK)
        ack["protocol_version"] = self.settings.supported_protocol_version
        ack["session_id"] = self.state.session_id
        ack["connection_id"] = self.connection_id
        await self._send(writer, ack)

    async def _send_session_end(self, writer: asyncio.StreamWriter) -> None:
        if self.recording.owner_connection_id != self.connection_id:
            return
        pw = self.owned_parquet
        if pw:
            pw.flush()
        await self._send(
            writer,
            {
                "type": MessageType.SESSION_END,
                "server_ts_ms": int(time.time() * 1000),
                "flushed": True,
                "depth_events_committed": self.state.depth_events_committed,
                "trade_events_committed": self.state.trade_events_committed,
            },
        )

    async def _send(self, writer: asyncio.StreamWriter, payload: dict[str, Any]) -> None:
        lock = self.recording.send_lock
        if lock:
            async with lock:
                writer.write(encode_message(payload))
                await writer.drain()
        else:
            writer.write(encode_message(payload))
            await writer.drain()


def _sync_queue_stats(recording: RecordingContext) -> None:
    if recording.ingest_queue and recording.state:
        recording.state.ingest_queue_depth = recording.ingest_queue.qsize()
    pw = recording.parquet
    if pw and recording.state:
        recording.state.parquet_buffer_depth = pw.buffer_depth_rows
        recording.state.parquet_buffer_trades = pw.buffer_trade_rows
        _sync_parquet_counters(recording.state, pw)


def _sync_parquet_counters(state: ServiceState, pw: ParquetSessionWriter) -> None:
    state.depth_events_committed = pw.depth_events_committed
    state.trade_events_committed = pw.trade_events_committed
    state.parquet_buffer_depth = pw.buffer_depth_rows
    state.parquet_buffer_trades = pw.buffer_trade_rows


def _handle_storage_failure(
    settings: Settings, state: ServiceState, recording: RecordingContext, exc: Exception
) -> None:
    state.storage_error = str(exc)
    sid = state.session_id
    if recording.parquet:
        try:
            recording.parquet.close()
        except Exception:
            pass
        recording.parquet = None
        recording.owner_connection_id = None
    if sid:
        try:
            quarantine_session(settings.data_dir, sid, f"write_failure:{exc}")
        except Exception:
            logger.exception("quarantine failed for %s", sid)
    state.last_integrity_note = "storage_failure"


async def ingest_worker(
    settings: Settings,
    state: ServiceState,
    ingest_queue: asyncio.Queue[dict[str, Any]],
    recording: RecordingContext,
) -> None:
    while True:
        msg = await ingest_queue.get()
        try:
            msg_type = msg.get("type")
            seq = msg.get("local_seq")
            duplicate = False
            if seq is not None and uses_market_seq(str(msg_type)):
                note = state.seq.observe_market(int(seq))
                if note == "duplicate_seq":
                    state.market_duplicates_suppressed += 1
                    state.last_integrity_note = "duplicate_seq"
                    duplicate = True
                elif note:
                    state.last_integrity_note = note

            pw = recording.parquet
            try:
                if duplicate:
                    pass
                elif msg_type == MessageType.DEPTH_EVENT:
                    state.depth_events += 1
                    if pw:
                        pw.append_depth(msg)
                        state.depth_events_committed = pw.depth_events_committed
                        state.parquet_buffer_depth = pw.buffer_depth_rows
                        state.storage_bytes = pw.storage_bytes()
                elif msg_type == MessageType.MARKET_DATA:
                    state.trade_events += 1
                    if pw:
                        pw.append_trade(msg)
                        state.trade_events_committed = pw.trade_events_committed
                        state.parquet_buffer_trades = pw.buffer_trade_rows
                        state.storage_bytes = pw.storage_bytes()
                elif msg_type == MessageType.CONNECTION_EVENT:
                    state.connection_events += 1
                elif msg_type == MessageType.GAP_EVENT:
                    state.last_integrity_note = "client_reported_gap"
            except ParquetIOError as exc:
                logger.exception("parquet write failed")
                _handle_storage_failure(settings, state, recording, exc)

            if (
                not duplicate
                and recording.pipeline
                and msg_type in (MessageType.DEPTH_EVENT, MessageType.MARKET_DATA)
            ):
                recording.pipeline.on_message(msg)

            state.ingest_queue_depth = ingest_queue.qsize()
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
        _sync_queue_stats(recording)
        try:
            async with lock:
                writer.write(encode_message(status_push(state)))
                await writer.drain()
        except (ConnectionResetError, BrokenPipeError, OSError):
            logger.debug("status_push connection lost")
        except Exception:
            logger.debug("status_push failed", exc_info=True)


async def drain_ingest_queue(ingest_queue: asyncio.Queue[dict[str, Any]], timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    while ingest_queue.qsize() > 0 and time.monotonic() < deadline:
        await asyncio.sleep(0.02)
    try:
        await asyncio.wait_for(ingest_queue.join(), timeout=max(0.1, deadline - time.monotonic()))
    except asyncio.TimeoutError:
        logger.warning("ingest queue drain timeout with %s items left", ingest_queue.qsize())


async def run_server(settings: Settings, state: ServiceState, stop: asyncio.Event | None = None) -> None:
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    audit_data_dir(settings.data_dir)
    stop = stop or asyncio.Event()
    ingest_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=settings.queue_maxsize)
    recording = RecordingContext(send_lock=asyncio.Lock())
    recording.ingest_queue = ingest_queue
    recording.state = state
    recording.pipeline = MarketPipeline(settings.data_dir, state)

    ingest_task = asyncio.create_task(ingest_worker(settings, state, ingest_queue, recording))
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
        await drain_ingest_queue(ingest_queue, timeout_s=20.0)
        if recording.parquet:
            recording.parquet.flush()
            recording.parquet.close()
            recording.parquet = None
        push_task.cancel()
        ingest_task.cancel()
        for task in (push_task, ingest_task):
            try:
                await task
            except asyncio.CancelledError:
                pass