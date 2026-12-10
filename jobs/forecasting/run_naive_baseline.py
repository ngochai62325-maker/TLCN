"""CLI chạy mô hình cơ sở Naive 1-step và xuất kết quả ra exports/forecast/models/."""
import argparse
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

MART_CSV = ROOT / "exports" / "forecast" / "forecasting_mart.csv"
OUT_DIR = ROOT / "exports" / "forecast" / "models"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mart-csv", type=Path, default=MART_CSV)
    parser.add_argument("--output-dir", type=Path, default=OUT_DIR)
    args = parser.parse_args(argv)

    import pandas as pd
    from forecasting.metrics import evaluate_predictions, validate_predictions
    from forecasting.naive import predict_naive

    mart_df = pd.read_csv(args.mart_csv)
    pred_df = predict_naive(mart_df)
    validate_predictions(pred_df, mart_df, expected_models=("naive",))
    metrics_df = evaluate_predictions(pred_df)

    args.output_dir.mkdir(parents=True, exist_ok=True)
    pred_df.to_csv(args.output_dir / "naive_predictions.csv", index=False)
    metrics_df.to_csv(args.output_dir / "naive_metrics.csv", index=False)
    print(metrics_df.to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
