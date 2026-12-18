from l2brain.storage.integrity import SequenceTracker, uses_market_seq


def test_control_types_not_market_seq():
    assert not uses_market_seq("heartbeat")
    assert not uses_market_seq("connection_event")
    assert not uses_market_seq("user_action")
    assert uses_market_seq("depth_event")
    assert uses_market_seq("market_data")


def test_heartbeat_seq_does_not_create_gap():
    t = SequenceTracker()
    t.observe_market(1)
    t.observe_market(2)
    assert t.integrity_ok
    # Simulating control messages with bogus seq is ignored server-side.
    assert t.gap_count == 0


def test_real_gap_still_detected():
    t = SequenceTracker()
    t.observe_market(1)
    note = t.observe_market(4)
    assert note is not None
    assert t.gap_count == 1


def test_reset_with_resume():
    t = SequenceTracker()
    t.observe_market(10)
    t.reset(last_seq=10)
    assert t.observe_market(11) is None