from __future__ import annotations

import time
from typing import Any

from l2brain.state import ServiceState


def status_payload(state: ServiceState, *, message_type: str) -> dict[str, Any]:
    """Build a status-bearing message. Never includes fabricated probabilities."""
    integrity = state.data_integrity
    return {
        "type": message_type,
        "server_ts_ms": int(time.time() * 1000),
        "service_connected": state.connected,
        "depth_events": state.depth_events,
        "trade_events": state.trade_events,
        "model_status": state.model_status,
        "integrity": integrity,
        "integrity_ok": integrity == "ok",
        "signal_state": state.signal_state,
        "dropped_events": state.dropped_events,
        "ingest_queue_depth": state.ingest_queue_depth,
        "events_queued": state.events_queued,
        "hud_mode": state.hud_mode,
        "active_opportunity_id": state.active_opportunity_id,
        "server_error": state.dropped_events > 0 or state.data_integrity != "ok",
    }


def heartbeat_ack(state: ServiceState) -> dict[str, Any]:
    return status_payload(state, message_type="heartbeat_ack")


def status_push(state: ServiceState) -> dict[str, Any]:
    return status_payload(state, message_type="status_push")