from __future__ import annotations

import json
import struct
from typing import Any


HEADER_SIZE = 4
HEADER_FMT = "!I"
MAX_BODY_BYTES = 8 * 1024 * 1024


def encode_message(payload: dict[str, Any]) -> bytes:
    body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if len(body) > MAX_BODY_BYTES:
        raise ValueError("message too large")
    return struct.pack(HEADER_FMT, len(body)) + body


def decode_messages(buffer: bytearray) -> tuple[list[dict[str, Any]], bytearray]:
    """Consume complete frames from buffer; return messages and leftover bytes."""
    messages: list[dict[str, Any]] = []
    offset = 0
    buf = buffer
    while len(buf) - offset >= HEADER_SIZE:
        (length,) = struct.unpack_from(HEADER_FMT, buf, offset)
        if length > MAX_BODY_BYTES:
            raise ValueError("frame length invalid")
        if len(buf) - offset < HEADER_SIZE + length:
            break
        start = offset + HEADER_SIZE
        end = start + length
        body = bytes(buf[start:end])
        offset = end
        messages.append(json.loads(body.decode("utf-8")))
    leftover = bytearray(buf[offset:])
    return messages, leftover