from l2brain.protocol.status_payload import status_payload
from l2brain.state import ServiceState
from l2brain.storage.integrity import SequenceTracker


def test_last_accepted_market_seq_in_status():
    state = ServiceState()
    state.seq = SequenceTracker()
    state.seq.observe_market(1)
    state.seq.observe_market(2)
    state.seq.observe_market(3)
    payload = status_payload(state, message_type="heartbeat_ack")
    assert payload["last_accepted_market_seq"] == 3


def test_last_accepted_zero_when_no_events():
    state = ServiceState()
    payload = status_payload(state, message_type="hello_ack")
    assert payload["last_accepted_market_seq"] == 0
    assert payload["last_received_market_seq"] == 0
    assert payload["market_duplicates_suppressed"] == 0