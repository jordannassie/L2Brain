from __future__ import annotations

import time
from pathlib import Path

from l2brain.book.orderbook import OrderBook
from l2brain.features.engine import FeatureEngine
from l2brain.instruments import tick_size_for_instrument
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

    def set_instrument(self, instrument: str) -> None:
        self._instrument = instrument
        tick = tick_size_for_instrument(instrument)
        self.book.tick_size = tick
        self.features.tick_size = tick
        self.inference.tick_size = tick
        self.state.model_status = self.inference.refresh_model_status(instrument)
        self.state.signal_state = "none"
        self.state.opportunity = None

    def on_message(self, msg: dict) -> None:
        msg_type = msg.get("type")
        ts_ms = int(msg.get("ts_local_ms") or msg.get("ts_exchange_ms") or time.time() * 1000)

        if msg_type == MessageType.DEPTH_EVENT:
            self.book.apply_depth(msg)
            snap = self.features.on_book(self.book, ts_ms)
            self._update_signal(snap, ts_ms)
        elif msg_type == MessageType.MARKET_DATA:
            if str(msg.get("market_data_type", "")).lower() == "last":
                self.features.on_trade(ts_ms, float(msg["price"]), int(msg["volume"]), self.book)
            snap = self.features.on_book(self.book, ts_ms)
            self._update_signal(snap, ts_ms)

        self._expire_opportunity(ts_ms)

    def _update_signal(self, snap, ts_ms: int) -> None:
        if not self._instrument:
            return
        self.state.model_status = self.inference.refresh_model_status(self._instrument)
        opp = self.inference.maybe_opportunity(snap, self._instrument)
        if opp is None:
            if self.state.opportunity and ts_ms >= int(self.state.opportunity.get("expires_ts_ms", 0)):
                self.state.signal_state = "none"
                self.state.opportunity = None
                self.state.active_opportunity_id = None
            return
        self._apply_opportunity(opp)

    def _expire_opportunity(self, ts_ms: int) -> None:
        active = self.inference.current_opportunity(ts_ms)
        if active is None:
            self.state.signal_state = "none"
            self.state.opportunity = None
            self.state.active_opportunity_id = None

    def _apply_opportunity(self, opp: Opportunity) -> None:
        self.state.signal_state = "buy" if opp.direction == "long" else "sell"
        self.state.active_opportunity_id = opp.opportunity_id
        self.state.opportunity = opp.to_prediction_message()

    def handle_user_action(self, msg: dict) -> None:
        from l2brain.ml.outcomes import record_opportunity_action

        action = str(msg.get("action", "")).lower()
        opp_id = msg.get("opportunity_id") or self.state.active_opportunity_id
        if not opp_id:
            return
        record_opportunity_action(
            self.inference.data_dir,
            opportunity_id=str(opp_id),
            action=action,
            instrument=str(msg.get("instrument") or self._instrument),
            meta=msg,
        )
        if action in ("accept", "skip", "disable"):
            self.state.signal_state = "none"
            self.state.opportunity = None
            self.state.active_opportunity_id = None
            self.inference._active = None