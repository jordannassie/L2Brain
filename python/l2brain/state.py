from __future__ import annotations

import time
from dataclasses import dataclass, field

from l2brain.storage.integrity import SequenceTracker


@dataclass
class ServiceState:
    connected: bool = False
    client_addr: str | None = None
    instrument: str = "—"
    contract: str = "—"
    session_id: str | None = None
    depth_events: int = 0
    trade_events: int = 0
    connection_events: int = 0
    heartbeats: int = 0
    dropped_events: int = 0
    seq: SequenceTracker = field(default_factory=SequenceTracker)
    recording_started_monotonic: float | None = None
    storage_bytes: int = 0
    model_status: str = "no_model"
    signal_state: str = "none"
    active_opportunity_id: str | None = None
    opportunity: dict | None = None
    storage_error: str | None = None
    depth_events_committed: int = 0
    trade_events_committed: int = 0
    last_integrity_note: str = "ok"
    _eps_window_start: float = field(default_factory=time.monotonic)
    _eps_window_count: int = 0
    events_per_second: float = 0.0

    def on_connect(self, addr: str) -> None:
        self.connected = True
        self.client_addr = addr
        self.recording_started_monotonic = time.monotonic()
        self.seq = SequenceTracker()

    def on_disconnect(self) -> None:
        self.connected = False
        self.client_addr = None

    def tick_rate(self) -> None:
        now = time.monotonic()
        elapsed = now - self._eps_window_start
        if elapsed >= 1.0:
            self.events_per_second = self._eps_window_count / elapsed
            self._eps_window_count = 0
            self._eps_window_start = now
        self._eps_window_count += 1

    @property
    def recording_duration_s(self) -> float:
        if self.recording_started_monotonic is None:
            return 0.0
        return time.monotonic() - self.recording_started_monotonic

    @property
    def data_integrity(self) -> str:
        if not self.connected and self.depth_events == 0 and self.trade_events == 0:
            return "idle"
        if self.seq.integrity_ok and self.last_integrity_note == "ok":
            return "ok"
        if self.seq.gap_count:
            return f"gaps:{self.seq.gap_count}"
        return self.last_integrity_note