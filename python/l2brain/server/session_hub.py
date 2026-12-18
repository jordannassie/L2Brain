from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any

from l2brain.config import Settings
from l2brain.state import ServiceState
from l2brain.storage.integrity import SequenceTracker
from l2brain.storage.parquet_writer import ParquetSessionWriter


@dataclass
class SessionRecorder:
    session_id: str
    seq: SequenceTracker = field(default_factory=SequenceTracker)
    parquet: ParquetSessionWriter | None = None
    owner_connection_id: str | None = None
    depth_events: int = 0
    trade_events: int = 0
    connection_events: int = 0
    dropped_events: int = 0
    market_duplicates_suppressed: int = 0
    last_integrity_note: str = "ok"
    last_received_market_seq: int = 0
    last_durable_market_seq: int = 0

    def reset_seq(self, *, last_seq: int | None) -> None:
        self.seq.reset(last_seq=last_seq)
        self.last_integrity_note = "ok"


@dataclass
class IngestEnvelope:
    session_id: str
    connection_id: str
    msg: dict[str, Any]


@dataclass
class RecorderHub:
    settings: Settings
    sessions: dict[str, SessionRecorder] = field(default_factory=dict)
    active_session_id: str | None = None
    ingest_queue: asyncio.Queue[IngestEnvelope] | None = None

    def __post_init__(self) -> None:
        if self.ingest_queue is None:
            self.ingest_queue = asyncio.Queue(maxsize=self.settings.queue_maxsize)

    def get_or_create(self, session_id: str) -> SessionRecorder:
        if session_id not in self.sessions:
            self.sessions[session_id] = SessionRecorder(session_id=session_id)
        return self.sessions[session_id]

    def active(self) -> SessionRecorder | None:
        if self.active_session_id and self.active_session_id in self.sessions:
            return self.sessions[self.active_session_id]
        return None

    def mirror_to_service_state(self, state: ServiceState) -> None:
        sess = self.active()
        if sess is None:
            return
        state.session_id = sess.session_id
        state.depth_events = sess.depth_events
        state.trade_events = sess.trade_events
        state.connection_events = sess.connection_events
        state.dropped_events = sess.dropped_events
        state.market_duplicates_suppressed = sess.market_duplicates_suppressed
        state.last_integrity_note = sess.last_integrity_note
        state.last_received_market_seq = sess.last_received_market_seq
        state.seq = sess.seq
        pw = sess.parquet
        if pw:
            state.depth_events_committed = pw.depth_events_committed
            state.trade_events_committed = pw.trade_events_committed
            state.parquet_buffer_depth = pw.buffer_depth_rows
            state.parquet_buffer_trades = pw.buffer_trade_rows
            state.storage_bytes = pw.bytes_written
            state.last_durable_market_seq = pw.durable_market_seq