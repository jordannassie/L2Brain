from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class SequenceTracker:
    """Tracks local_seq per session for gap detection."""

    last_seq: int | None = None
    gaps: list[tuple[int, int]] = field(default_factory=list)
    duplicate_count: int = 0
    out_of_order_count: int = 0

    def observe(self, seq: int) -> str | None:
        """
        Returns None if OK, or a short integrity note.
        """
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
        # gap: seq > expected
        self.gaps.append((expected, seq - 1))
        self.last_seq = seq
        return f"gap_{expected}_{seq - 1}"

    @property
    def gap_count(self) -> int:
        return len(self.gaps)

    @property
    def integrity_ok(self) -> bool:
        return self.gap_count == 0 and self.duplicate_count == 0 and self.out_of_order_count == 0