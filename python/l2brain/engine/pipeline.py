from __future__ import annotations

import time
from pathlib import Path

from l2brain.book.orderbook import OrderBook
from l2brain.features.engine import FeatureEngine
from l2brain.ml.inference import InferenceEngine
from l2brain.ml.opportunity import Opportunity
from l2brain.protocol.messages import MessageType
from l2brain.state import ServiceState


class MarketPipeline:
    def __init__(self, data_dir: Path, state: ServiceState, tick_size: float = 0.25) -> None:
        self.state = state
        self.book = OrderBook(tick_size=tick_size)
        self.features = FeatureEngine(tick_size=tick_size)
        self.inference = InferenceEngine(data_dir, tick_size=tick_size)
        self._instrument = ""
        self._last_push_id: str | None = None

    def set_instrument(self, instrument: str) -> None:
        self._instrument = instrument
        self.state.model_status = self.inference.refresh_model_status(instrument)

    def on_message(self, msg: dict) -> Opportunity | None:
        msg_type = msg.get("type")
        ts_ms = int(msg.get("ts_local_ms") or msg.get("ts_exchange_ms") or time.time() * 1000)

        if msg_type == MessageType.DEPTH_EVENT:
            self.book.apply_depth(msg)
            snap = self.features.on_book(self.book, ts_ms)
            self._update_signal(snap)
        elif msg_type == MessageType.MARKET_DATA:
            if str(msg.get("market_data_type", "")).lower() == "last":
                self.features.on_trade(ts_ms, float(msg["price"]), int(msg["volume"]), self.book)
            snap = self.features.on_book(self.book, ts_ms)
            self._update_signal(snap)

        return self.inference.current_opportunity()

    def _update_signal(self, snap) -> None:
        if not self._instrument:
            return
        self.state.model_status = self.inference.refresh_model_status(self._instrument)
        opp = self.inference.maybe_opportunity(snap, self._instrument)
        if opp is None:
            self.state.signal_state = "none"
            self.state.active_opportunity_id = None
            return
        self.state.signal_state = "buy" if opp.direction == "long" else "sell"
        self.state.active_opportunity_id = opp.opportunity_id
        self._last_push_id = opp.opportunity_id