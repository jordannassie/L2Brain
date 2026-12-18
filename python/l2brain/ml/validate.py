from __future__ import annotations

import argparse
import json
from pathlib import Path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate challenger and optionally promote")
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--instrument", default="NQ")
    parser.add_argument("--model-id", required=True)
    parser.add_argument("--promote", action="store_true", help="Mark promoted after validation report exists")
    args = parser.parse_args(argv)

    meta_path = args.data_dir / "models" / args.instrument.upper() / args.model_id / "model_meta.json"
    if not meta_path.exists():
        print(f"Missing {meta_path}")
        return 1
    report = args.data_dir / "models" / args.instrument.upper() / args.model_id / "validation_report.json"
    if not report.exists():
        print("validation_report.json required (from backtest). Cannot validate.")
        return 2
    report_data = json.loads(report.read_text(encoding="utf-8"))
    if not report_data.get("passed"):
        print("Validation report did not pass; model stays blocked.")
        return 3

    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    meta["validated"] = True
    if args.promote:
        meta["promoted"] = True
        meta["validated_at"] = report_data.get("validated_at")
        for other in (args.data_dir / "models" / args.instrument.upper()).iterdir():
            if not other.is_dir() or other.name == args.model_id:
                continue
            other_meta = other / "model_meta.json"
            if other_meta.exists():
                om = json.loads(other_meta.read_text(encoding="utf-8"))
                om["promoted"] = False
                other_meta.write_text(json.dumps(om, indent=2), encoding="utf-8")
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print("Model marked validated" + (" and promoted" if args.promote else ""))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())