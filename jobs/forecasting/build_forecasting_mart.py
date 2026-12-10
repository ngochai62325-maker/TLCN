"""CLI xây dựng bảng đặc trưng forecasting_mart.csv và kiểm định chống rò rỉ DQ19."""
import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from forecasting.mart import build_mart, check_dq19  # noqa: E402

INPUT_CSV = ROOT / "exports" / "forecast" / "gold_prices_monthly.csv"
OUT_DIR = ROOT / "exports" / "forecast"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-csv", type=Path, default=INPUT_CSV)
    parser.add_argument("--output-dir", type=Path, default=OUT_DIR)
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args(argv)

    import pandas as pd

    raw = pd.read_csv(args.input_csv)
    mart_path = args.output_dir / "forecasting_mart.csv"
    if args.verify_only:
        mart = pd.read_csv(mart_path)
    else:
        mart = build_mart(raw)
        args.output_dir.mkdir(parents=True, exist_ok=True)
        mart.to_csv(mart_path, index=False)

    report = check_dq19(raw, mart)
    (args.output_dir / "dq19_mart_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
