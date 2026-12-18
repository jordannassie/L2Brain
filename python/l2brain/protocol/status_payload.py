from __future__ import annotations

import time
from typing import Any

from l2brain.state import ServiceState


def _ui_state(state: ServiceState) -> str:
    if state.storage_error:
        return "ERROR"
    if not state.connected:
        return "DISCONNECTED"
    integrity = state.data_integrity
    if integrity not in ("ok", "idle"):
        return "ERROR"
    if state.recorder_only:
        return "RECORDING"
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
        "depth_events_pending": state.depth_events_pending,
        "trade_events_pending": state.trade_events_pending,
        "ingest_queue_depth": state.ingest_queue_depth,
        "parquet_buffer_depth": state.parquet_buffer_depth,
        "parquet_buffer_trades": state.parquet_buffer_trades,
        "model_status": state.model_status,
        "integrity": integrity,
        "integrity_ok": integrity in ("ok", "idle"),
        "signal_state": state.signal_state,
        "ui_state": _ui_state(state),
        "dropped_events": state.dropped_events,
        "client_dropped_events": state.client_dropped_events,
        "storage_error": state.storage_error,
        "last_accepted_market_seq": state.seq.last_seq if state.seq.last_seq is not None else 0,
        "last_received_market_seq": state.last_received_market_seq,
        "last_durable_market_seq": state.last_durable_market_seq,
        "market_duplicates_suppressed": state.market_duplicates_suppressed,
        "recorder_only": state.recorder_only,
    }
    if state.opportunity:
        payload["opportunity"] = state.opportunity
    return payload


def heartbeat_ack(state: ServiceState) -> dict[str, Any]:
    return status_payload(state, message_type="heartbeat_ack")


def status_push(state: ServiceState) -> dict[str, Any]:
    return status_payload(state, message_type="status_push")