from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field


@dataclass
class RollingWindow:
    window_ms: int
    points: deque[tuple[int, float]] = field(default_factory=deque)

    def add(self, ts_ms: int, value: float) -> None:
        self.points.append((ts_ms, value))
        self._trim(ts_ms)

    def _trim(self, now_ms: int) -> None:
        cutoff = now_ms - self.window_ms
        while self.points and self.points[0][0] < cutoff:
            self.points.popleft()

    def sum(self, now_ms: int) -> float:
        self._trim(now_ms)
        return sum(v for _, v in self.points)

    def count(self, now_ms: int) -> int:
        self._trim(now_ms)
        return len(self.points)

    def mean(self, now_ms: int) -> float:
        self._trim(now_ms)
        if not self.points:
            return 0.0
        return self.sum(now_ms) / len(self.points)