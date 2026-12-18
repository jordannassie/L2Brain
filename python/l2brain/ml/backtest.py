"""Chronological backtest skeleton — writes validation_report.json when criteria met."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--instrument", default="NQ")
    parser.add_argument("--model-id", required=True)
    parser.add_argument("--commission", type=float, default=2.50)
    parser.add_argument("--slippage-ticks", type=float, default=1.0)
    parser.add_argument("--latency-ms", type=int, default=150)
    args = parser.parse_args(argv)

    out_dir = args.data_dir / "models" / args.instrument.upper() / args.model_id
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / "validation_report.json"

    # Placeholder until feature-labeled replay pipeline feeds full simulation.
    report = {
        "passed": False,
        "reason": "insufficient_labeled_replay_data",
        "commission": args.commission,
        "slippage_ticks": args.slippage_ticks,
        "latency_ms": args.latency_ms,
        "validated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"Wrote {report_path} (passed=false until replay dataset ready)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())