from l2brain.protocol.messages import MessageType
from l2brain.protocol.status_payload import heartbeat_ack, status_payload
from l2brain.state import ServiceState


def test_heartbeat_ack_fields():
    state = ServiceState()
    state.connected = True
    state.depth_events = 10
    state.trade_events = 2
    msg = heartbeat_ack(state)
    assert msg["type"] == "heartbeat_ack"
    assert msg["depth_events"] == 10
    assert msg["trade_events"] == 2
    assert msg["model_status"] == "no_model"
    assert msg["signal_state"] == "none"
    assert msg["integrity_ok"] is True
    assert "probability" not in msg
    assert msg["ui_state"] == "RECORDING"
    assert "depth_events_committed" in msg


def test_stats_shape():
    state = ServiceState()
    state.model_status = "ready"
    state.signal_state = "none"
    msg = status_payload(state, message_type=MessageType.STATS)
    assert msg["model_status"] == "ready"
    assert msg["signal_state"] == "none"