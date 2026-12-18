from __future__ import annotations

from dataclasses import dataclass, field

from l2brain.book.orderbook import OrderBook
from l2brain.features.rolling import RollingWindow

WINDOWS_MS = (500, 2_000, 10_000)


@dataclass
class FeatureSnapshot:
    ts_ms: int
    mid: float
    spread: float
    imbalance_l5: float
    bid_vol_l5: int
    ask_vol_l5: int
    wall_bid_dist_ticks: float
    wall_ask_dist_ticks: float
    absorption_bid: float
    absorption_ask: float
    replenish_bid: float
    replenish_ask: float
    stack_pull_bid: float
    stack_pull_ask: float
    agg_buy_vol: float
    agg_sell_vol: float
    sweep_score: float
    velocity: float
    volatility: float
    windows: dict[str, dict[str, float]] = field(default_factory=dict)


class FeatureEngine:
    def __init__(self, tick_size: float = 0.25) -> None:
        self.tick_size = tick_size
        self._prev_bid_l5 = 0
        self._prev_ask_l5 = 0
        self._last_mid = 0.0
        self._trade_buy = {w: RollingWindow(w) for w in WINDOWS_MS}
        self._trade_sell = {w: RollingWindow(w) for w in WINDOWS_MS}
        self._mid_vel = {w: RollingWindow(w) for w in WINDOWS_MS}
        self._mid_buf: list[tuple[int, float]] = []

    def on_trade(self, ts_ms: int, price: float, volume: int, book: OrderBook) -> None:
        side = "buy"
        if book.best_ask > 0 and price >= book.best_ask:
            side = "buy"
        elif book.best_bid > 0 and price <= book.best_bid:
            side = "sell"
        windows = self._trade_buy if side == "buy" else self._trade_sell
        for w in WINDOWS_MS:
            windows[w].add(ts_ms, float(volume))

    def on_book(self, book: OrderBook, ts_ms: int) -> FeatureSnapshot:
        bid_l5 = book.total_volume("bid", 5)
        ask_l5 = book.total_volume("ask", 5)
        denom = bid_l5 + ask_l5
        imbalance = (bid_l5 - ask_l5) / denom if denom else 0.0

        wall_bid, wall_ask = self._wall_distances(book)
        absorption_bid, absorption_ask = self._absorption(book, bid_l5, ask_l5)
        replenish_bid = max(0, bid_l5 - self._prev_bid_l5) if bid_l5 >= self._prev_bid_l5 else 0.0
        replenish_ask = max(0, ask_l5 - self._prev_ask_l5) if ask_l5 >= self._prev_ask_l5 else 0.0
        stack_pull_bid = max(0, self._prev_bid_l5 - bid_l5)
        stack_pull_ask = max(0, self._prev_ask_l5 - ask_l5)
        self._prev_bid_l5 = bid_l5
        self._prev_ask_l5 = ask_l5

        mid = book.mid()
        if mid > 0:
            if self._last_mid > 0:
                delta = (mid - self._last_mid) / self.tick_size
                for w in WINDOWS_MS:
                    self._mid_vel[w].add(ts_ms, delta)
            self._last_mid = mid
            self._mid_buf.append((ts_ms, mid))
            self._mid_buf = [(t, m) for t, m in self._mid_buf if t >= ts_ms - max(WINDOWS_MS)]

        velocity = self._mid_vel[2_000].mean(ts_ms)
        volatility = self._range_volatility(ts_ms)

        agg_buy = {str(w): self._trade_buy[w].sum(ts_ms) for w in WINDOWS_MS}
        agg_sell = {str(w): self._trade_sell[w].sum(ts_ms) for w in WINDOWS_MS}
        sweep = agg_buy["500"] - agg_sell["500"] if agg_buy or agg_sell else 0.0

        snap = FeatureSnapshot(
            ts_ms=ts_ms,
            mid=mid,
            spread=book.spread(),
            imbalance_l5=imbalance,
            bid_vol_l5=bid_l5,
            ask_vol_l5=ask_l5,
            wall_bid_dist_ticks=wall_bid,
            wall_ask_dist_ticks=wall_ask,
            absorption_bid=absorption_bid,
            absorption_ask=absorption_ask,
            replenish_bid=replenish_bid,
            replenish_ask=replenish_ask,
            stack_pull_bid=stack_pull_bid,
            stack_pull_ask=stack_pull_ask,
            agg_buy_vol=agg_buy["2000"],
            agg_sell_vol=agg_sell["2000"],
            sweep_score=sweep,
            velocity=velocity,
            volatility=volatility,
            windows={
                "agg_buy": agg_buy,
                "agg_sell": agg_sell,
            },
        )
        return snap

    def _wall_distances(self, book: OrderBook) -> tuple[float, float]:
        bid_levels = book.depth_levels("bid", 10)
        ask_levels = book.depth_levels("ask", 10)
        wall_thresh = 80
        bid_dist = 0.0
        for price, vol in bid_levels:
            if vol >= wall_thresh and book.best_bid > 0:
                bid_dist = (book.best_bid - price) / self.tick_size
                break
        ask_dist = 0.0
        for price, vol in ask_levels:
            if vol >= wall_thresh and book.best_ask > 0:
                ask_dist = (price - book.best_ask) / self.tick_size
                break
        return bid_dist, ask_dist

    @staticmethod
    def _absorption(book: OrderBook, bid_l5: int, ask_l5: int) -> tuple[float, float]:
        # Proxy: relative depth consumption vs opposite side (updated each event).
        total = bid_l5 + ask_l5
        if total == 0:
            return 0.0, 0.0
        return ask_l5 / total, bid_l5 / total

    def _range_volatility(self, ts_ms: int) -> float:
        window = 10_000
        mids = [m for t, m in self._mid_buf if t >= ts_ms - window]
        if len(mids) < 2:
            return 0.0
        return (max(mids) - min(mids)) / self.tick_size