from l2brain.storage.integrity import SequenceTracker


def test_sequence_ok():
    t = SequenceTracker()
    assert t.observe(1) is None
    assert t.observe(2) is None
    assert t.integrity_ok


def test_gap_detected():
    t = SequenceTracker()
    t.observe(1)
    note = t.observe(5)
    assert note is not None
    assert t.gap_count == 1
    assert not t.integrity_ok