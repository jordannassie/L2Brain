"""Train challenger LightGBM models from recorded Parquet sessions (offline)."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

FEATURE_COLUMNS = [
    "imbalance_l5",
    "spread",
    "velocity",
    "volatility",
    "sweep_score",
    "agg_buy_vol",
    "agg_sell_vol",
    "wall_bid_dist_ticks",
    "wall_ask_dist_ticks",
]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Train challenger L2Brain model (not auto-promoted)")
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--instrument", default="NQ")
    parser.add_argument("--min-profit-ticks", type=int, default=20)
    args = parser.parse_args(argv)

    try:
        import lightgbm as lgb
        import pyarrow.parquet as pq
    except ImportError:
        print("Install ML extras: pip install -e 'python/.[ml]'", file=sys.stderr)
        return 1

    sessions = args.data_dir / "sessions"
    if not sessions.exists():
        print("No sessions directory; record live data first.", file=sys.stderr)
        return 1

    rows: list[list[float]] = []
    labels: list[int] = []
    # Minimal offline trainer: requires feature parquet chunks (phase 5+ export) or manual dataset.
    feature_files = list(sessions.glob("*/features.parquet"))
    if not feature_files:
        print(
            "No features.parquet in sessions yet. Record live data, then run feature export "
            "(or wait for automated session feature writer). Challenger not created.",
            file=sys.stderr,
        )
        return 2

    for fp in feature_files:
        table = pq.read_table(fp)
        for row in table.to_pylist():
            if row.get("instrument_root", args.instrument).upper() != args.instrument.upper():
                continue
            rows.append([float(row.get(c, 0.0)) for c in FEATURE_COLUMNS])
            labels.append(int(row.get("label", 0)))

    if len(rows) < 500:
        print(f"Insufficient labeled rows ({len(rows)}). Need more recorded sessions.", file=sys.stderr)
        return 2

    split = int(len(rows) * 0.8)
    train_x, val_x = rows[:split], rows[split:]
    train_y, val_y = labels[:split], labels[split:]

    train_ds = lgb.Dataset(train_x, label=train_y)
    val_ds = lgb.Dataset(val_x, label=val_y)
    params = {
        "objective": "binary",
        "metric": "auc",
        "learning_rate": 0.05,
        "num_leaves": 31,
        "verbose": -1,
    }
    booster = lgb.train(params, train_ds, valid_sets=[val_ds], num_boost_round=200)

    model_id = f"challenger-{args.instrument.upper()}-{int(__import__('time').time())}"
    out_dir = args.data_dir / "models" / args.instrument.upper() / model_id
    out_dir.mkdir(parents=True, exist_ok=True)
    model_path = out_dir / "model.txt"
    booster.save_model(str(model_path))

    meta = {
        "model_id": model_id,
        "instrument_root": args.instrument.upper(),
        "validated": False,
        "promoted": False,
        "min_profit_ticks": args.min_profit_ticks,
        "rows": len(rows),
        "note": "Challenger only; run l2brain.ml.validate to promote.",
    }
    (out_dir / "model_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(f"Wrote challenger {model_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())