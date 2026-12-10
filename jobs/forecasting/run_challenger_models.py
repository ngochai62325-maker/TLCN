"""CLI huấn luyện 2 mô hình đối chứng (sarimax_exog và huber)."""
import argparse
import json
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
    parser.add_argument("--models", nargs="+", default=["sarimax_exog", "huber"])
    parser.add_argument("--n-splits", type=int, default=5)
    parser.add_argument("--n-perm-repeats", type=int, default=30)
    args = parser.parse_args(argv)

    import pandas as pd
    from forecasting.challenger_models import run_challenger_pipeline
    from forecasting.metrics import validate_model_predictions

    mart_df = pd.read_csv(args.mart_csv)
    selected = tuple(args.models)
    pred_df, metrics_df, fi_df, tuning_summary = run_challenger_pipeline(
        mart_df, selected_models=selected, n_splits=args.n_splits, n_perm_repeats=args.n_perm_repeats,
    )
    val_report = validate_model_predictions(pred_df, mart_df, expected_models=selected)

    args.output_dir.mkdir(parents=True, exist_ok=True)
    pred_df.to_csv(args.output_dir / "challenger_predictions.csv", index=False)
    metrics_df.to_csv(args.output_dir / "challenger_metrics.csv", index=False)
    fi_df.to_csv(args.output_dir / "challenger_feature_importance.csv", index=False)
    (args.output_dir / "challenger_tuning_summary.json").write_text(json.dumps(tuning_summary, indent=2), encoding="utf-8")

    print(json.dumps(val_report, indent=2))
    print(metrics_df.to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
