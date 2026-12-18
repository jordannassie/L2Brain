from __future__ import annotations

import json
from enum import StrEnum
from typing import Any


class MessageType(StrEnum):
    HELLO = "hello"
    HELLO_ACK = "hello_ack"
    DEPTH_EVENT = "depth_event"
    MARKET_DATA = "market_data"
    CONNECTION_EVENT = "connection_event"
    GAP_EVENT = "gap_event"
    HEARTBEAT = "heartbeat"
    ERROR = "error"
    STATS_REQUEST = "stats_request"
    STATS = "stats"
    HEARTBEAT_ACK = "heartbeat_ack"
    STATUS_PUSH = "status_push"
    SESSION_END = "session_end"
    USER_ACTION = "user_action"


REQUIRED_HELLO = frozenset(
    {"type", "protocol_version", "client", "session_id", "instrument", "contract"}
)

REQUIRED_DEPTH = frozenset(
    {
        "type",
        "local_seq",
        "instrument",
        "ts_exchange_ms",
        "ts_local_ms",
        "side",
        "operation",
        "position",
        "price",
        "volume",
        "market_data_type",
    }
)

REQUIRED_MARKET_DATA = frozenset(
    {
        "type",
        "local_seq",
        "instrument",
        "ts_exchange_ms",
        "ts_local_ms",
        "market_data_type",
        "price",
        "volume",
    }
)


def parse_message(raw: str | bytes) -> dict[str, Any]:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    return json.loads(raw)


def validate_message(msg: dict[str, Any], *, supported_version: int) -> str | None:
    msg_type = msg.get("type")
    if not msg_type:
        return "missing type"

    if msg_type == MessageType.HELLO:
        missing = REQUIRED_HELLO - msg.keys()
        if missing:
            return f"hello missing fields: {sorted(missing)}"
        if int(msg["protocol_version"]) != supported_version:
            return f"unsupported protocol_version {msg['protocol_version']}"
        return None

    if msg_type == MessageType.DEPTH_EVENT:
        missing = REQUIRED_DEPTH - msg.keys()
        if missing:
            return f"depth_event missing fields: {sorted(missing)}"
        return None

    if msg_type == MessageType.MARKET_DATA:
        missing = REQUIRED_MARKET_DATA - msg.keys()
        if missing:
            return f"market_data missing fields: {sorted(missing)}"
        return None

    if msg_type in (MessageType.HEARTBEAT, MessageType.CONNECTION_EVENT, MessageType.STATS_REQUEST):
        return None

    if msg_type == MessageType.GAP_EVENT:
        if "local_seq" not in msg:
            return "missing local_seq"
        return None

    if msg_type == MessageType.USER_ACTION:
        return None

    if msg_type == MessageType.HELLO_ACK:
        return None

    return f"unknown type {msg_type!r}"