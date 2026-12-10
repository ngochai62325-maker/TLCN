"""CLI sàng lọc và chạy 2 mô hình dự báo độ phức tạp thấp cạnh tranh với XGBoost."""
import argparse
import json
from pathlib import Path
import sys

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from forecasting.challenger_models import (  # noqa: E402
    ALL_CANDIDATES,
    DEFAULT_SELECTED_MODELS,
    run_challenger_pipeline,
    screen_challenger_models,
)
from forecasting.metrics import validate_model_predictions  # noqa: E402

MART_CSV = ROOT / "exports" / "forecast" / "forecasting_mart.csv"
OUT_DIR = ROOT / "exports" / "forecast" / "models"


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Screen low-complexity forecasting challengers and run the selected 2 models."
    )
    parser.add_argument("--mart-csv", type=Path, default=MART_CSV)
    parser.add_argument("--output-dir", type=Path, default=OUT_DIR)
    parser.add_argument("--models", nargs="+", default=list(DEFAULT_SELECTED_MODELS))
    parser.add_argument("--candidates", nargs="+", default=list(ALL_CANDIDATES))
    parser.add_argument("--n-splits", type=int, default=5)
    parser.add_argument("--n-perm-repeats", type=int, default=30)
    parser.add_argument("--screen-only", action="store_true")
    parser.add_argument("--skip-screening", action="store_true")
    args = parser.parse_args(argv)

    mart_df = pd.read_csv(args.mart_csv)
    args.output_dir.mkdir(parents=True, exist_ok=True)

    if not args.skip_screening:
        screening_df = screen_challenger_models(
            mart_df,
            candidate_names=args.candidates,
            n_splits=args.n_splits,
        )
        screening_path = args.output_dir / "challenger_screening.csv"
        screening_df.to_csv(screening_path, index=False)
        print("=== CHALLENGER SCREENING SUMMARY (SORTED BY TRAIN CV RMSE) ===")
        cols_to_show = [
            "model_name",
            "family",
            "complexity_tier",
            "n_complexity_units",
            "cv_rmse",
            "train_rmse",
            "test_mae_2023_2025",
            "test_rmse_2023_2025",
            "test_mape_2023_2025",
            "test_mae_2023",
            "test_mae_2024_2025",
        ]
        print(screening_df[cols_to_show].to_string(index=False))

    if args.screen_only:
        return 0

    selected = tuple(args.models)
    pred_df, metrics_df, fi_df, tuning_summary = run_challenger_pipeline(
        mart_df,
        selected_models=selected,
        n_splits=args.n_splits,
        n_perm_repeats=args.n_perm_repeats,
    )
    val_report = validate_model_predictions(
        pred_df,
        mart_df,
        expected_models=selected,
    )

    pred_df.to_csv(args.output_dir / "challenger_predictions.csv", index=False)
    metrics_df.to_csv(args.output_dir / "challenger_metrics.csv", index=False)
    fi_df.to_csv(args.output_dir / "challenger_feature_importance.csv", index=False)
    (args.output_dir / "challenger_tuning_summary.json").write_text(
        json.dumps(tuning_summary, indent=2), encoding="utf-8"
    )

    print("\n=== CHALLENGER VALIDATION REPORT ===")
    print(json.dumps(val_report, indent=2))
    print("\n=== CHALLENGER EVALUATION METRICS (TEST 2023-2025) ===")
    print(metrics_df.to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
