import pytest

from l2brain.protocol.codec import decode_messages, encode_message
from l2brain.protocol.messages import MessageType, validate_message


def test_roundtrip_frame():
    payload = {"type": "hello", "protocol_version": 1, "client": "t"}
    raw = encode_message(payload)
    msgs, leftover = decode_messages(bytearray(raw))
    assert leftover == bytearray()
    assert msgs[0]["type"] == "hello"


def test_partial_buffer():
    payload = {"type": "heartbeat", "local_seq": 1}
    raw = encode_message(payload)
    msgs, leftover = decode_messages(bytearray(raw[:6]))
    assert msgs == []
    msgs2, leftover2 = decode_messages(bytearray(raw[:6]) + bytearray(raw[6:]))
    assert len(msgs2) == 1


def test_validate_hello():
    hello = {
        "type": MessageType.HELLO,
        "protocol_version": 1,
        "client": "nt8",
        "session_id": "s1",
        "instrument": "NQ",
        "contract": "NQ MAR26",
    }
    assert validate_message(hello, supported_version=1) is None


def test_validate_hello_bad_version():
    hello = {
        "type": MessageType.HELLO,
        "protocol_version": 99,
        "client": "nt8",
        "session_id": "s1",
        "instrument": "NQ",
        "contract": "NQ MAR26",
    }
    assert "unsupported" in (validate_message(hello, supported_version=1) or "")


def test_oversized_frame():
    from l2brain.protocol.codec import MAX_BODY_BYTES

    big = "a" * (MAX_BODY_BYTES + 1)
    with pytest.raises(ValueError):
        encode_message({"x": big})