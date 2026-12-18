from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any


def outcomes_path(data_dir: Path) -> Path:
    p = data_dir / "memory" / "opportunity_outcomes.jsonl"
    p.parent.mkdir(parents=True, exist_ok=True)
    return p


def record_outcome(data_dir: Path, payload: dict[str, Any]) -> None:
    payload = {**payload, "recorded_ts_ms": int(time.time() * 1000)}
    path = outcomes_path(data_dir)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(payload, separators=(",", ":")) + "\n")


def record_opportunity_action(
    data_dir: Path,
    *,
    opportunity_id: str,
    action: str,
    instrument: str,
    meta: dict[str, Any] | None = None,
) -> None:
    record_outcome(
        data_dir,
        {
            "opportunity_id": opportunity_id,
            "action": action,
            "instrument": instrument,
            "meta": meta or {},
        },
    )