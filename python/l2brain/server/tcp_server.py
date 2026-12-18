from __future__ import annotations

import asyncio
import logging
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any

from l2brain.config import Settings
from l2brain.engine.pipeline import MarketPipeline
from l2brain.protocol.codec import decode_messages, encode_message
from l2brain.protocol.messages import MessageType, validate_message
from l2brain.protocol.status_payload import heartbeat_ack, status_payload, status_push
from l2brain.server.session_hub import IngestEnvelope, RecorderHub, SessionRecorder
from l2brain.state import ServiceState
from l2brain.storage.atomic_io import ParquetIOError
from l2brain.storage.integrity import uses_market_seq
from l2brain.storage.parquet_writer import ParquetSessionWriter
from l2brain.storage.session_catalog import audit_data_dir, mark_ml_ineligible, quarantine_session

logger = logging.getLogger(__name__)

SERVER_HEARTBEAT_INTERVAL_S = 2.0


@dataclass
class RecordingContext:
    stream_writer: asyncio.StreamWriter | None = None
    send_lock: asyncio.Lock | None = None
    pipeline: MarketPipeline | None = None
    hub: RecorderHub | None = None


@dataclass
class ClientSession:
    settings: Settings
    state: ServiceState
    recording: RecordingContext
    connection_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    buffer: bytearray = field(default_factory=bytearray)
    bound_session: SessionRecorder | None = None
    _superseded: bool = False

    @property
    def hub(self) -> RecorderHub:
        assert self.recording.hub is not None
        return self.recording.hub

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
                    await self._dispatch_incoming(msg, writer)
                    if self._superseded:
                        break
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
        sess = self.bound_session
        if sess and sess.owner_connection_id == self.connection_id:
            await drain_hub_ingest(self.hub, timeout_s=10.0)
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

    def _is_stale(self) -> bool:
        sess = self.bound_session
        if sess is None:
            return False
        return sess.owner_connection_id not in (None, self.connection_id)

    async def _dispatch_incoming(self, msg: dict[str, Any], writer: asyncio.StreamWriter) -> None:
        msg_type = msg.get("type")
        if msg_type == MessageType.HELLO:
            await self._handle_hello(msg, writer)
            return

        if self._is_stale():
            self._superseded = True
            return

        sess = self.bound_session
        if sess is None:
            return

        if msg_type == MessageType.USER_ACTION:
            if not self.settings.recorder_only and self.recording.pipeline:
                self.recording.pipeline.handle_user_action(msg)
            self._mirror_status()
            await self._send(writer, status_payload(self.state, message_type=MessageType.STATS))
            return

        if msg_type == MessageType.HEARTBEAT:
            self.state.heartbeats += 1
            if msg.get("client_dropped_events") is not None:
                self.state.client_dropped_events = int(msg["client_dropped_events"])
            self._mirror_status()
            await self._send(writer, heartbeat_ack(self.state))
            return

        if msg_type == MessageType.STATS_REQUEST:
            self._mirror_status()
            await self._send(writer, status_payload(self.state, message_type=MessageType.STATS))
            return

        try:
            assert self.hub.ingest_queue is not None
            self.hub.ingest_queue.put_nowait(
                IngestEnvelope(session_id=sess.session_id, connection_id=self.connection_id, msg=msg)
            )
        except asyncio.QueueFull:
            sess.dropped_events += 1
            sess.last_integrity_note = "queue_overflow"
            self._mirror_status()
            return

        seq = msg.get("local_seq")
        if seq is not None and uses_market_seq(str(msg_type)):
            sess.last_received_market_seq = max(sess.last_received_market_seq, int(seq))
            self._mirror_status()

    async def _handle_hello(self, msg: dict[str, Any], writer: asyncio.StreamWriter) -> None:
        err = validate_message(msg, supported_version=self.settings.supported_protocol_version)
        if err:
            await self._send(writer, {"type": MessageType.ERROR, "message": err})
            return

        session_id = str(msg["session_id"])
        sess = self.hub.get_or_create(session_id)
        prev_owner = sess.owner_connection_id
        if prev_owner and prev_owner != self.connection_id:
            logger.info("hello for %s supersedes connection %s", session_id, prev_owner)

        self.bound_session = sess
        self.hub.active_session_id = session_id
        sess.owner_connection_id = self.connection_id

        self.state.session_id = session_id
        self.state.instrument = str(msg["instrument"])
        self.state.contract = str(msg.get("contract", ""))
        self.state.storage_error = None
        self.state.recorder_only = self.settings.recorder_only
        if self.settings.recorder_only:
            self.state.model_status = "recorder"
            self.state.signal_state = "none"
            self.state.opportunity = None

        last_seq = msg.get("last_market_seq")
        sess.reset_seq(last_seq=int(last_seq) if last_seq is not None else None)

        existing = sess.parquet
        if existing is not None and not existing.is_closed and existing.session_id == session_id:
            pass
        else:
            try:
                sess.parquet = ParquetSessionWriter(
                    self.settings.data_dir,
                    session_id,
                    self.settings.parquet_flush_rows,
                    self.settings.parquet_flush_seconds,
                )
                sess.parquet.write_session_meta(msg)
            except ParquetIOError as exc:
                self.state.storage_error = str(exc)
                await self._send(
                    writer,
                    {"type": MessageType.ERROR, "message": f"storage_init_failed:{exc}"},
                )
                return

        if not self.settings.recorder_only and self.recording.pipeline is None:
            self.recording.pipeline = MarketPipeline(self.settings.data_dir, self.state)
        if self.recording.pipeline and not self.settings.recorder_only:
            self.recording.pipeline.set_instrument(self.state.instrument)

        self._mirror_status()
        ack = status_payload(self.state, message_type=MessageType.HELLO_ACK)
        ack["protocol_version"] = self.settings.supported_protocol_version
        ack["session_id"] = session_id
        ack["connection_id"] = self.connection_id
        await self._send(writer, ack)

    def _mirror_status(self) -> None:
        self.hub.mirror_to_service_state(self.state)
        q = self.hub.ingest_queue
        if q is not None:
            self.state.ingest_queue_depth = q.qsize()

    async def _send_session_end(self, writer: asyncio.StreamWriter) -> None:
        sess = self.bound_session
        if sess is None or sess.owner_connection_id != self.connection_id:
            return
        pw = sess.parquet
        if pw:
            await asyncio.get_running_loop().run_in_executor(None, pw.flush)
        self._mirror_status()
        await self._send(
            writer,
            {
                "type": MessageType.SESSION_END,
                "server_ts_ms": int(time.time() * 1000),
                "flushed": True,
                "depth_events_committed": self.state.depth_events_committed,
                "trade_events_committed": self.state.trade_events_committed,
                "last_durable_market_seq": self.state.last_durable_market_seq,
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


def _handle_storage_failure(
    settings: Settings, state: ServiceState, sess: SessionRecorder, exc: Exception
) -> None:
    state.storage_error = str(exc)
    sid = sess.session_id
    if sess.parquet:
        try:
            sess.parquet.close()
        except Exception:
            pass
        sess.parquet = None
    if sid:
        try:
            quarantine_session(settings.data_dir, sid, f"write_failure:{exc}")
        except Exception:
            logger.exception("quarantine failed for %s", sid)
    sess.last_integrity_note = "storage_failure"


async def ingest_worker(
    settings: Settings,
    state: ServiceState,
    hub: RecorderHub,
    recording: RecordingContext,
) -> None:
    while True:
        env = await hub.ingest_queue.get()
        try:
            sess = hub.sessions.get(env.session_id)
            if sess is None:
                continue
            if env.connection_id != sess.owner_connection_id:
                continue

            msg = env.msg
            msg_type = msg.get("type")
            seq = msg.get("local_seq")
            duplicate = False
            if seq is not None and uses_market_seq(str(msg_type)):
                note = sess.seq.observe_market(int(seq))
                if note == "duplicate_seq":
                    sess.market_duplicates_suppressed += 1
                    sess.last_integrity_note = "duplicate_seq"
                    duplicate = True
                elif note:
                    sess.last_integrity_note = note
                    if note.startswith("gap_") or note == "out_of_order":
                        try:
                            mark_ml_ineligible(
                                settings.data_dir,
                                sess.session_id,
                                f"integrity:{note}",
                            )
                        except Exception:
                            logger.exception("ml_ineligible mark failed")

            pw = sess.parquet
            try:
                if duplicate:
                    pass
                elif msg_type == MessageType.DEPTH_EVENT:
                    sess.depth_events += 1
                    if pw:
                        pw.append_depth(msg)
                elif msg_type == MessageType.MARKET_DATA:
                    sess.trade_events += 1
                    if pw:
                        pw.append_trade(msg)
                elif msg_type == MessageType.CONNECTION_EVENT:
                    sess.connection_events += 1
                elif msg_type == MessageType.GAP_EVENT:
                    sess.last_integrity_note = "client_reported_gap"
            except ParquetIOError as exc:
                logger.exception("parquet buffer failed")
                _handle_storage_failure(settings, state, sess, exc)

            if (
                not duplicate
                and not settings.recorder_only
                and recording.pipeline
                and msg_type in (MessageType.DEPTH_EVENT, MessageType.MARKET_DATA)
            ):
                recording.pipeline.on_message(msg)

            if hub.active_session_id == sess.session_id:
                hub.mirror_to_service_state(state)
                state.ingest_queue_depth = hub.ingest_queue.qsize()
                state.tick_rate()
        finally:
            hub.ingest_queue.task_done()


async def parquet_flush_loop(
    settings: Settings,
    state: ServiceState,
    hub: RecorderHub,
    executor: ThreadPoolExecutor,
    stop: asyncio.Event,
) -> None:
    loop = asyncio.get_running_loop()
    while not stop.is_set():
        await asyncio.sleep(min(0.25, settings.parquet_flush_seconds))
        for sess in list(hub.sessions.values()):
            pw = sess.parquet
            if pw is None or pw.is_closed or not pw.should_flush():
                continue
            try:
                await loop.run_in_executor(executor, pw.flush)
                sess.last_durable_market_seq = pw.durable_market_seq
                if hub.active_session_id == sess.session_id:
                    hub.mirror_to_service_state(state)
            except ParquetIOError as exc:
                logger.exception("parquet flush failed")
                _handle_storage_failure(settings, state, sess, exc)


async def server_push_loop(
    state: ServiceState, recording: RecordingContext, hub: RecorderHub, stop: asyncio.Event
) -> None:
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
        hub.mirror_to_service_state(state)
        state.ingest_queue_depth = hub.ingest_queue.qsize()
        try:
            async with lock:
                writer.write(encode_message(status_push(state)))
                await writer.drain()
        except (ConnectionResetError, BrokenPipeError, OSError):
            logger.debug("status_push connection lost")
        except Exception:
            logger.debug("status_push failed", exc_info=True)


async def drain_hub_ingest(hub: RecorderHub, timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    while hub.ingest_queue.qsize() > 0 and time.monotonic() < deadline:
        await asyncio.sleep(0.02)
    try:
        await asyncio.wait_for(hub.ingest_queue.join(), timeout=max(0.1, deadline - time.monotonic()))
    except asyncio.TimeoutError:
        logger.warning("ingest drain timeout with %s left", hub.ingest_queue.qsize())


async def run_server(settings: Settings, state: ServiceState, stop: asyncio.Event | None = None) -> None:
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    audit_data_dir(settings.data_dir)
    state.recorder_only = settings.recorder_only
    if settings.recorder_only:
        state.model_status = "recorder"

    stop = stop or asyncio.Event()
    hub = RecorderHub(settings=settings)
    recording = RecordingContext(send_lock=asyncio.Lock(), hub=hub)
    executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="l2brain-parquet")

    ingest_task = asyncio.create_task(ingest_worker(settings, state, hub, recording))
    flush_task = asyncio.create_task(parquet_flush_loop(settings, state, hub, executor, stop))
    push_task = asyncio.create_task(server_push_loop(state, recording, hub, stop))

    async def on_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        session = ClientSession(settings, state, recording)
        await session.handle(reader, writer)

    server = await asyncio.start_server(on_client, settings.host, settings.port)
    addrs = ", ".join(str(sock.getsockname()) for sock in server.sockets or [])
    logger.info(
        "L2Brain listening on %s (recorder_only=%s)",
        addrs,
        settings.recorder_only,
    )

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
        await drain_hub_ingest(hub, timeout_s=30.0)
        for sess in hub.sessions.values():
            if sess.parquet and not sess.parquet.is_closed:
                sess.parquet.flush()
                sess.parquet.close()
        push_task.cancel()
        ingest_task.cancel()
        flush_task.cancel()
        stop.set()
        for task in (push_task, ingest_task, flush_task):
            try:
                await task
            except asyncio.CancelledError:
                pass
        executor.shutdown(wait=True)