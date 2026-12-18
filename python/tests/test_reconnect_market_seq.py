"""Reconnect hello must use server last accepted seq, not an ahead-of-server client seq."""

from l2brain.storage.integrity import SequenceTracker


def test_wrong_resume_hides_missing_stream_or_rejects_catchup():
    tracker = SequenceTracker()
    for seq in range(1, 11):
        assert tracker.observe_market(seq) is None
    assert tracker.last_seq == 10

    # Client mistakenly resumes hello with locally generated 50 (server only accepted 10).
    tracker.reset(last_seq=50)
    # Queued catch-up events still numbered 11+ are rejected.
    assert tracker.observe_market(11) == "out_of_order"
    tracker.reset(last_seq=10)
    assert tracker.observe_market(11) is None


def test_correct_server_resume_no_gap():
    tracker = SequenceTracker()
    for seq in range(1, 11):
        tracker.observe_market(seq)

    tracker.reset(last_seq=10)
    assert tracker.observe_market(11) is None
    assert tracker.integrity_ok