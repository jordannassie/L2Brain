from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class OrderBook:
    """Reconstructed bid/ask book from NT8 depth events (actual prices)."""

    tick_size: float = 0.25
    bids: dict[float, int] = field(default_factory=dict)
    asks: dict[float, int] = field(default_factory=dict)
    best_bid: float = 0.0
    best_ask: float = 0.0

    def apply_depth(self, msg: dict) -> None:
        side = str(msg.get("side", "")).lower()
        op = str(msg.get("operation", "")).lower()
        price = float(msg["price"])
        volume = int(msg["volume"])
        book = self.bids if side.startswith("bid") else self.asks

        if op == "remove" or volume <= 0:
            book.pop(price, None)
        elif op in ("add", "update"):
            book[price] = volume
        else:
            book[price] = volume

        if "best_bid" in msg:
            self.best_bid = float(msg.get("best_bid") or 0.0)
        if "best_ask" in msg:
            self.best_ask = float(msg.get("best_ask") or 0.0)
        if self.best_bid <= 0 and self.bids:
            self.best_bid = max(self.bids)
        if self.best_ask <= 0 and self.asks:
            self.best_ask = min(self.asks)

    def mid(self) -> float:
        if self.best_bid > 0 and self.best_ask > 0:
            return (self.best_bid + self.best_ask) / 2.0
        return self.best_bid or self.best_ask or 0.0

    def spread(self) -> float:
        if self.best_bid > 0 and self.best_ask > 0:
            return self.best_ask - self.best_bid
        return 0.0

    def depth_levels(self, side: str, n: int = 10) -> list[tuple[float, int]]:
        if side.lower().startswith("bid"):
            prices = sorted(self.bids.keys(), reverse=True)[:n]
            return [(p, self.bids[p]) for p in prices]
        prices = sorted(self.asks.keys())[:n]
        return [(p, self.asks[p]) for p in prices]

    def total_volume(self, side: str, levels: int = 5) -> int:
        return sum(v for _, v in self.depth_levels(side, levels))