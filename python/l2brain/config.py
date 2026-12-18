from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _clean_env(value: str | None, default: str) -> str:
    if not value:
        return default
    cleaned = value.strip().strip('"').strip("'").strip()
    return cleaned or default


def _data_dir() -> Path:
    raw = _clean_env(os.environ.get("L2BRAIN_DATA_DIR"), "")
    if raw:
        return Path(raw).expanduser().resolve()
    # Repo root data/ when running from python/, else cwd/data
    here = Path(__file__).resolve().parents[2]
    candidate = here.parent / "data"
    if candidate.parent.name == "L2Brain":
        return candidate
    return Path.cwd() / "data"


@dataclass(frozen=True)
class Settings:
    host: str = "127.0.0.1"
    port: int = 7878
    data_dir: Path = _data_dir()
    queue_maxsize: int = 50_000
    parquet_flush_rows: int = 2_000
    parquet_flush_seconds: float = 5.0
    supported_protocol_version: int = 1

    @staticmethod
    def load() -> Settings:
        host = _clean_env(os.environ.get("L2BRAIN_HOST"), "127.0.0.1")
        port = int(_clean_env(os.environ.get("L2BRAIN_PORT"), "7878"))
        q = int(_clean_env(os.environ.get("L2BRAIN_QUEUE_MAX"), "50000"))
        return Settings(
            host=host,
            port=port,
            data_dir=_data_dir(),
            queue_maxsize=q,
        )