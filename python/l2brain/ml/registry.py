from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class ModelRecord:
    instrument_root: str
    path: Path
    validated: bool
    promoted: bool
    min_profit_ticks: int
    metadata: dict


def models_dir(data_dir: Path) -> Path:
    return data_dir / "models"


def list_models(data_dir: Path, instrument_root: str) -> list[ModelRecord]:
    root = models_dir(data_dir) / instrument_root.upper()
    if not root.exists():
        return []
    out: list[ModelRecord] = []
    for meta_path in root.glob("*/model_meta.json"):
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        model_path = meta_path.parent / "model.txt"
        out.append(
            ModelRecord(
                instrument_root=instrument_root.upper(),
                path=model_path,
                validated=bool(meta.get("validated")),
                promoted=bool(meta.get("promoted")),
                min_profit_ticks=int(meta.get("min_profit_ticks", 20)),
                metadata=meta,
            )
        )
    return out


def active_validated_model(data_dir: Path, instrument_root: str) -> ModelRecord | None:
    candidates = [
        m
        for m in list_models(data_dir, instrument_root)
        if m.validated and m.promoted and m.path.exists()
    ]
    if not candidates:
        return None
    return sorted(candidates, key=lambda m: m.metadata.get("validated_at", ""), reverse=True)[0]