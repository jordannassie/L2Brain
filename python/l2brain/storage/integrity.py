from __future__ import annotations

from dataclasses import dataclass, field

from l2brain.protocol.messages import MessageType

MARKET_SEQ_TYPES = frozenset(
    {
        MessageType.DEPTH_EVENT,
        MessageType.MARKET_DATA,
        MessageType.GAP_EVENT,
    }
)


def uses_market_seq(msg_type: str | None) -> bool:
    return msg_type in MARKET_SEQ_TYPES


@dataclass
class SequenceTracker:
    """Tracks market event local_seq only (control messages must not advance the stream)."""

    last_seq: int | None = None
    gaps: list[tuple[int, int]] = field(default_factory=list)
    duplicate_count: int = 0
    out_of_order_count: int = 0

    def reset(self, *, last_seq: int | None = None) -> None:
        self.last_seq = last_seq
        self.gaps.clear()
        self.duplicate_count = 0
        self.out_of_order_count = 0

    def observe_market(self, seq: int) -> str | None:
        """Returns None if OK, or a short integrity note."""
        if self.last_seq is None:
            self.last_seq = seq
            return None

        expected = self.last_seq + 1
        if seq == expected:
            self.last_seq = seq
            return None
        if seq == self.last_seq:
            self.duplicate_count += 1
            return "duplicate_seq"
        if seq < self.last_seq:
            self.out_of_order_count += 1
            return "out_of_order"
        self.gaps.append((expected, seq - 1))
        self.last_seq = seq
        return f"gap_{expected}_{seq - 1}"

    @property
    def gap_count(self) -> int:
        return len(self.gaps)

    @property
    def integrity_ok(self) -> bool:
        return (
            self.gap_count == 0
            and self.duplicate_count == 0
            and self.out_of_order_count == 0
        )