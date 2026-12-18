from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Any

from l2brain.config import Settings
from l2brain.engine.pipeline import MarketPipeline
from l2brain.ml.outcomes import record_outcome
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
    pipeline: MarketPipeline | None = None
    stream_writer: asyncio.StreamWriter | None = None
    send_lock: asyncio.Lock | None = None
    last_prediction_id: str | None = None


@dataclass
class ServerRuntime:
    ingest_queue: asyncio.Queue[dict[str, Any]]
    recording: RecordingContext = field(default_factory=RecordingContext)


class ClientSession:
    def __init__(
        self,
        settings: Settings,
        state: ServiceState,
        runtime: ServerRuntime,
    ) -> None:
        self.settings = settings
        self.state = state
        self.runtime = runtime
        self.buffer = bytearray()

    @property
    def recording(self) -> RecordingContext:
        return self.runtime.recording

    @property
    def ingest_queue(self) -> asyncio.Queue[dict[str, Any]]:
        return self.runtime.ingest_queue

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
            self.recording.pipeline = None
            self.recording.stream_writer = None
            self.state.on_disconnect()
            writer.close()
            await writer.wait_closed()

    async def _dispatch_incoming(self, msg: dict[str, Any], writer: asyncio.StreamWriter) -> None:
        msg_type = msg.get("type")
        self.state.ingest_queue_depth = self.ingest_queue.qsize()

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
            self.recording.pipeline = MarketPipeline(self.settings.data_dir, self.state)
            self.recording.pipeline.set_instrument(self.state.instrument)
            self._refresh_hud_mode()
            ack = status_payload(self.state, message_type=MessageType.HELLO_ACK)
            ack["protocol_version"] = self.settings.supported_protocol_version
            ack["session_id"] = self.state.session_id
            await self._send(writer, ack)
            return

        if msg_type == MessageType.HEARTBEAT:
            self.state.heartbeats += 1
            await self._send(writer, heartbeat_ack(self.state))
            await maybe_push_prediction(self.state, self.recording, writer)
            return

        if msg_type == MessageType.STATS_REQUEST:
            await self._send(writer, status_payload(self.state, message_type=MessageType.STATS))
            return

        if msg_type == "trade_feedback":
            record_outcome(self.settings.data_dir, msg)
            return

        if msg_type == "goodbye":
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
            return

        if msg_type in (MessageType.DEPTH_EVENT, MessageType.MARKET_DATA):
            try:
                self.ingest_queue.put_nowait(msg)
                self.state.events_queued += 1
                if msg_type == MessageType.DEPTH_EVENT:
                    self.state.depth_events += 1
                else:
                    self.state.trade_events += 1
            except asyncio.QueueFull:
                self.state.dropped_events += 1
                logger.warning("ingest queue full; dropping %s", msg_type)
            return

        try:
            self.ingest_queue.put_nowait(msg)
            self.state.events_queued += 1
        except asyncio.QueueFull:
            self.state.dropped_events += 1

    def _refresh_hud_mode(self) -> None:
        if self.state.dropped_events or not self.state.seq.integrity_ok:
            self.state.hud_mode = "error"
        elif self.state.model_status == "no_model":
            self.state.hud_mode = "recording"
        elif self.state.signal_state in ("buy", "sell"):
            self.state.hud_mode = "trade"
        else:
            self.state.hud_mode = "waiting"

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


async def maybe_push_prediction(
    state: ServiceState,
    recording: RecordingContext,
    writer: asyncio.StreamWriter,
) -> None:
    pipeline = recording.pipeline
    if pipeline is None:
        return
    opp = pipeline.inference.current_opportunity()
    if opp is None:
        recording.last_prediction_id = None
        return
    if recording.last_prediction_id == opp.opportunity_id:
        return
    recording.last_prediction_id = opp.opportunity_id
    lock = recording.send_lock
    payload = opp.to_prediction_message()
    if lock:
        async with lock:
            writer.write(encode_message(payload))
            await writer.drain()
    else:
        writer.write(encode_message(payload))
        await writer.drain()


async def ingest_worker(
    state: ServiceState,
    runtime: ServerRuntime,
) -> None:
    ingest_queue = runtime.ingest_queue
    recording = runtime.recording
    while True:
        msg = await ingest_queue.get()
        try:
            state.ingest_queue_depth = ingest_queue.qsize()
            msg_type = msg.get("type")
            seq = msg.get("local_seq")
            if seq is not None:
                note = state.seq.observe(int(seq))
                if note and note != "duplicate_seq":
                    state.last_integrity_note = note

            pipeline = recording.pipeline
            if pipeline is not None and msg_type in (MessageType.DEPTH_EVENT, MessageType.MARKET_DATA):
                pipeline.on_message(msg)

            pw = recording.parquet
            if msg_type == MessageType.DEPTH_EVENT:
                if pw:
                    pw.append_depth(msg)
                    state.storage_bytes = pw.storage_bytes()
            elif msg_type == MessageType.MARKET_DATA:
                if pw:
                    pw.append_trade(msg)
                    state.storage_bytes = pw.storage_bytes()
            elif msg_type == MessageType.CONNECTION_EVENT:
                state.connection_events += 1
            elif msg_type == MessageType.GAP_EVENT:
                state.last_integrity_note = "client_reported_gap"

            if state.dropped_events or not state.seq.integrity_ok:
                state.hud_mode = "error"
            elif state.model_status == "no_model":
                state.hud_mode = "recording"
            elif state.signal_state in ("buy", "sell"):
                state.hud_mode = "trade"
            else:
                state.hud_mode = "waiting"

            state.tick_rate()
        finally:
            ingest_queue.task_done()


async def server_push_loop(state: ServiceState, runtime: ServerRuntime, stop: asyncio.Event) -> None:
    recording = runtime.recording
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
            await maybe_push_prediction(state, recording, writer)
        except Exception:
            logger.debug("status_push failed", exc_info=True)


async def drain_ingest_queue(ingest_queue: asyncio.Queue[dict[str, Any]], timeout_s: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_s
    while ingest_queue.qsize() > 0 and time.monotonic() < deadline:
        await asyncio.sleep(0.05)
    try:
        await asyncio.wait_for(ingest_queue.join(), timeout=max(0.1, deadline - time.monotonic()))
    except asyncio.TimeoutError:
        remaining = ingest_queue.qsize()
        if remaining:
            logger.warning("ingest queue drain timeout with %s items left", remaining)


async def run_server(settings: Settings, state: ServiceState, stop: asyncio.Event | None = None) -> None:
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    stop = stop or asyncio.Event()
    runtime = ServerRuntime(ingest_queue=asyncio.Queue(maxsize=settings.queue_maxsize))
    runtime.recording.send_lock = asyncio.Lock()

    ingest_task = asyncio.create_task(ingest_worker(state, runtime))
    push_task = asyncio.create_task(server_push_loop(state, runtime, stop))

    async def on_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        session = ClientSession(settings, state, runtime)
        await session.handle(reader, writer)

    server = await asyncio.start_server(on_client, settings.host, settings.port)
    addrs = ", ".join(str(sock.getsockname()) for sock in server.sockets or [])
    logger.info("L2Brain listening on %s", addrs)

    serve_task = asyncio.create_task(server.serve_forever())
    try:
        await stop.wait()
    finally:
        logger.info("shutdown: closing server and flushing storage")
        server.close()
        await server.wait_closed()
        serve_task.cancel()
        try:
            await serve_task
        except asyncio.CancelledError:
            pass
        if runtime.recording.parquet:
            runtime.recording.parquet.flush()
            runtime.recording.parquet.close()
            runtime.recording.parquet = None
        await drain_ingest_queue(runtime.ingest_queue)
        push_task.cancel()
        ingest_task.cancel()
        for task in (push_task, ingest_task):
            try:
                await task
            except asyncio.CancelledError:
                pass