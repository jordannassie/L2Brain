from __future__ import annotations

import logging
import time
import uuid
from pathlib import Path

from l2brain.features.engine import FeatureSnapshot
from l2brain.ml.opportunity import Opportunity
from l2brain.ml.registry import active_validated_model

logger = logging.getLogger(__name__)

try:
    import lightgbm as lgb
except ImportError:  # pragma: no cover - optional until train extras installed
    lgb = None  # type: ignore[assignment]


class InferenceEngine:
    """Runs only promoted+validated models. Otherwise returns no signal."""

    def __init__(self, data_dir: Path, tick_size: float = 0.25, min_profit_ticks: int = 20) -> None:
        self.data_dir = data_dir
        self.tick_size = tick_size
        self.min_profit_ticks = min_profit_ticks
        self._models: dict[str, object] = {}
        self._model_ids: dict[str, str] = {}
        self._active: Opportunity | None = None

    def instrument_root(self, instrument: str) -> str:
        token = instrument.split()[0].upper()
        if token.startswith("MNQ"):
            return "MNQ"
        if token.startswith("NQ"):
            return "NQ"
        return token

    def refresh_model_status(self, instrument: str) -> str:
        root = self.instrument_root(instrument)
        rec = active_validated_model(self.data_dir, root)
        if not rec:
            self._models.pop(root, None)
            return "no_model"
        if lgb is None:
            return "no_model"
        if root not in self._models:
            try:
                self._models[root] = lgb.Booster(model_file=str(rec.path))
                self._model_ids[root] = rec.metadata.get("model_id", rec.path.parent.name)
            except Exception:
                logger.exception("failed to load model for %s", root)
                return "no_model"
        return "validated"

    def maybe_opportunity(self, snap: FeatureSnapshot, instrument: str) -> Opportunity | None:
        status = self.refresh_model_status(instrument)
        if status != "validated" or lgb is None:
            self._active = None
            return None

        root = self.instrument_root(instrument)
        booster = self._models.get(root)
        if booster is None or snap.mid <= 0:
            self._active = None
            return None

        # Feature vector order must match training pipeline (see ml/train.py).
        vector = [
            snap.imbalance_l5,
            snap.spread,
            snap.velocity,
            snap.volatility,
            snap.sweep_score,
            snap.agg_buy_vol,
            snap.agg_sell_vol,
            snap.wall_bid_dist_ticks,
            snap.wall_ask_dist_ticks,
        ]
        try:
            proba = booster.predict([vector])  # type: ignore[union-attr]
            if hasattr(proba, "__len__"):
                score = float(proba[0])
            else:
                score = float(proba)
        except Exception:
            logger.debug("inference failed", exc_info=True)
            self._active = None
            return None

        direction = "wait"
        if score > 0.62:
            direction = "long"
        elif score < 0.38:
            direction = "short"

        if direction == "wait":
            self._active = None
            return None

        tp_dist = self.min_profit_ticks * self.tick_size
        stop_dist = max(8, self.min_profit_ticks // 2) * self.tick_size
        if direction == "long":
            entry = snap.mid
            stop = entry - stop_dist
            target = entry + tp_dist
        else:
            entry = snap.mid
            stop = entry + stop_dist
            target = entry - tp_dist

        opp = Opportunity(
            opportunity_id=str(uuid.uuid4()),
            instrument=instrument,
            direction=direction,
            entry=entry,
            stop=stop,
            target=target,
            p_fill=min(max(abs(score - 0.5) * 2.0, 0.0), 1.0),
            p_target_before_stop=min(max(score if direction == "long" else 1.0 - score, 0.0), 1.0),
            expires_ts_ms=snap.ts_ms + 15_000,
            model_id=self._model_ids.get(root, "unknown"),
        )
        self._active = opp
        return opp

    def current_opportunity(self, now_ms: int | None = None) -> Opportunity | None:
        if self._active is None:
            return None
        now = now_ms if now_ms is not None else int(time.time() * 1000)
        if now >= self._active.expires_ts_ms:
            self._active = None
        return self._active