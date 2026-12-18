from __future__ import annotations

import time
from typing import Any

from l2brain.state import ServiceState


def _ui_state(state: ServiceState) -> str:
    if state.storage_error or (state.dropped_events > 0 and not state.connected):
        return "ERROR"
    if not state.connected:
        return "DISCONNECTED"
    integrity = state.data_integrity
    if integrity != "ok":
        return "ERROR"
    if state.signal_state == "buy":
        return "TRADE_BUY"
    if state.signal_state == "sell":
        return "TRADE_SELL"
    if state.model_status not in ("no_model", "", "idle"):
        return "WAITING"
    return "RECORDING"


def status_payload(state: ServiceState, *, message_type: str) -> dict[str, Any]:
    """Build a status-bearing message. Never includes fabricated probabilities."""
    integrity = state.data_integrity
    payload: dict[str, Any] = {
        "type": message_type,
        "server_ts_ms": int(time.time() * 1000),
        "service_connected": state.connected,
        "depth_events": state.depth_events,
        "trade_events": state.trade_events,
        "depth_events_committed": state.depth_events_committed,
        "trade_events_committed": state.trade_events_committed,
        "model_status": state.model_status,
        "integrity": integrity,
        "integrity_ok": integrity == "ok",
        "signal_state": state.signal_state,
        "ui_state": _ui_state(state),
        "dropped_events": state.dropped_events,
        "storage_error": state.storage_error,
    }
    if state.opportunity:
        payload["opportunity"] = state.opportunity
    return payload


def heartbeat_ack(state: ServiceState) -> dict[str, Any]:
    return status_payload(state, message_type="heartbeat_ack")


def status_push(state: ServiceState) -> dict[str, Any]:
    return status_payload(state, message_type="status_push")