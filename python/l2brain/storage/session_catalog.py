from __future__ import annotations

import logging
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from l2brain.storage.atomic_io import load_json, validate_parquet_file

logger = logging.getLogger(__name__)

LEGACY_DEPTH = "depth_events.parquet"
LEGACY_TRADES = "trades.parquet"
MANIFEST = "manifest.json"


def sessions_root(data_dir: Path) -> Path:
    return data_dir / "sessions"


def quarantine_root(data_dir: Path) -> Path:
    return data_dir / "quarantine" / "sessions"


def session_dir(data_dir: Path, session_id: str) -> Path:
    return sessions_root(data_dir) / session_id


def _mark_quarantined(manifest_path: Path, reason: str) -> None:
    if manifest_path.exists():
        try:
            data = load_json(manifest_path)
        except Exception:
            data = {}
    else:
        data = {}
    data["quarantined"] = True
    data["quarantine_reason"] = reason
    data["quarantined_at"] = datetime.now(timezone.utc).isoformat()
    manifest_path.write_text(
        __import__("json").dumps(data, indent=2),
        encoding="utf-8",
    )


def mark_ml_ineligible(data_dir: Path, session_id: str, reason: str) -> None:
    """Flag session manifest without moving or deleting data."""
    folder = session_dir(data_dir, session_id)
    manifest_path = folder / MANIFEST
    if manifest_path.exists():
        try:
            data = load_json(manifest_path)
        except Exception:
            data = {}
    else:
        data = {"session_id": session_id, "format": "chunk_v1"}
    data["ml_eligible"] = False
    data["ml_ineligible_reason"] = reason
    data["ml_ineligible_at"] = datetime.now(timezone.utc).isoformat()
    folder.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(__import__("json").dumps(data, indent=2), encoding="utf-8")
    logger.warning("session %s marked ml_ineligible: %s", session_id, reason)


def quarantine_session(data_dir: Path, session_id: str, reason: str) -> Path:
    """Move session folder to quarantine; never deletes raw bytes."""
    src = session_dir(data_dir, session_id)
    if not src.exists():
        return quarantine_root(data_dir) / session_id
    dest_parent = quarantine_root(data_dir)
    dest_parent.mkdir(parents=True, exist_ok=True)
    dest = dest_parent / f"{session_id}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}"
    if dest.exists():
        dest = dest_parent / f"{session_id}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ%f')}"
    shutil.move(str(src), str(dest))
    logger.warning("quarantined session %s -> %s (%s)", session_id, dest, reason)
    return dest


def validate_session_folder(folder: Path) -> tuple[bool, str]:
    manifest_path = folder / MANIFEST
    if manifest_path.exists():
        try:
            manifest = load_json(manifest_path)
        except Exception as exc:
            return False, f"manifest_invalid:{exc}"
        if manifest.get("quarantined"):
            return False, "quarantined"
        if manifest.get("ml_eligible") is False:
            return False, "ml_ineligible"
        for chunk in manifest.get("depth_chunks", []):
            p = folder / chunk
            if not validate_parquet_file(p):
                return False, f"corrupt_depth_chunk:{chunk}"
        for chunk in manifest.get("trade_chunks", []):
            p = folder / chunk
            if not validate_parquet_file(p):
                return False, f"corrupt_trade_chunk:{chunk}"
        legacy_depth = folder / LEGACY_DEPTH
        if legacy_depth.exists() and not validate_parquet_file(legacy_depth):
            return False, "corrupt_legacy_depth"
        legacy_trades = folder / LEGACY_TRADES
        if legacy_trades.exists() and not validate_parquet_file(legacy_trades):
            return False, "corrupt_legacy_trades"
        return True, "ok"

    # Legacy session without manifest
    legacy_depth = folder / LEGACY_DEPTH
    if legacy_depth.exists() and not validate_parquet_file(legacy_depth):
        return False, "corrupt_legacy_depth"
    legacy_trades = folder / LEGACY_TRADES
    if legacy_trades.exists() and not validate_parquet_file(legacy_trades):
        return False, "corrupt_legacy_trades"
    return True, "ok"


def list_trainable_sessions(data_dir: Path) -> list[Path]:
    root = sessions_root(data_dir)
    if not root.exists():
        return []
    ok_paths: list[Path] = []
    for folder in sorted(root.iterdir()):
        if not folder.is_dir():
            continue
        valid, reason = validate_session_folder(folder)
        if valid:
            ok_paths.append(folder)
        else:
            logger.info("skipping session %s for training (%s)", folder.name, reason)
    return ok_paths


def audit_data_dir(data_dir: Path) -> list[dict[str, Any]]:
    """Scan sessions; quarantine corrupt; return audit report entries."""
    report: list[dict[str, Any]] = []
    root = sessions_root(data_dir)
    if not root.exists():
        return report
    for folder in sorted(root.iterdir()):
        if not folder.is_dir():
            continue
        valid, reason = validate_session_folder(folder)
        entry = {"session_id": folder.name, "valid": valid, "reason": reason}
        if not valid and reason != "quarantined":
            quarantine_session(data_dir, folder.name, reason)
            entry["quarantined"] = True
        report.append(entry)
    return report