from __future__ import annotations

from dataclasses import dataclass


@dataclass
class Opportunity:
    opportunity_id: str
    instrument: str
    direction: str
    entry: float
    stop: float
    target: float
    p_fill: float
    p_target_before_stop: float
    expires_ts_ms: int
    model_id: str

    def to_prediction_message(self) -> dict:
        return {
            "type": "prediction",
            "opportunity_id": self.opportunity_id,
            "instrument": self.instrument,
            "direction": self.direction,
            "entry": self.entry,
            "stop": self.stop,
            "target": self.target,
            "p_fill": self.p_fill,
            "p_target_before_stop": self.p_target_before_stop,
            "expires_ts_ms": self.expires_ts_ms,
            "model_id": self.model_id,
        }