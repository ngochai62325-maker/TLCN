"""CLI chạy dự báo đa chân trời (h = 1..6 tháng) và xuất báo cáo DQ19."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
for p in (ROOT, ROOT / "src"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

DEFAULT_RAW_CSV = ROOT / "exports" / "forecast" / "gold_prices_monthly.csv"
DEFAULT_MART_CSV = ROOT / "exports" / "forecast" / "forecasting_mart.csv"
DEFAULT_OUT_DIR = ROOT / "exports" / "forecast" / "multi_horizon"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-csv", type=Path, default=DEFAULT_RAW_CSV)
    parser.add_argument("--mart-csv", type=Path, default=DEFAULT_MART_CSV)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--horizons", default="1,2,3,4,5,6")
    parser.add_argument("--n-splits", type=int, default=5)
    parser.add_argument("--n-perm-repeats", type=int, default=30)
    args = parser.parse_args(argv)

    import pandas as pd
    from forecasting.multi_horizon import run_multi_horizon_pipeline

    horizons = tuple(int(x.strip()) for x in args.horizons.split(",") if x.strip())
    raw_df = pd.read_csv(args.raw_csv)
    mart_df = pd.read_csv(args.mart_csv)

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    res = run_multi_horizon_pipeline(
        mart_df=mart_df,
        raw_df=raw_df,
        horizons=horizons,
        n_splits=args.n_splits,
        n_perm_repeats=args.n_perm_repeats,
        output_dir=out_dir,
    )

    res["predictions_df"].to_csv(out_dir / "multi_horizon_predictions.csv", index=False)
    res["metrics_df"].to_csv(out_dir / "multi_horizon_metrics.csv", index=False)
    res["future_df"].to_csv(out_dir / "future_forecast_2026_h1_h6.csv", index=False)
    res["recursive_predictions_df"].to_csv(out_dir / "multi_horizon_recursive_predictions.csv", index=False)
    res["recursive_metrics_df"].to_csv(out_dir / "multi_horizon_recursive_metrics.csv", index=False)
    res["recursive_future_df"].to_csv(out_dir / "future_forecast_2026_recursive_h1_h6.csv", index=False)
    res["comparison_df"].to_csv(out_dir / "direct_vs_recursive_comparison.csv", index=False)
    if not res["feature_importance_df"].empty:
        res["feature_importance_df"].to_csv(out_dir / "multi_horizon_feature_importance.csv", index=False)
    (out_dir / "multi_horizon_tuning_summary.json").write_text(
        json.dumps(res["tuning_summary"], indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (out_dir / "dq19_multi_horizon_audit.json").write_text(
        json.dumps(res["audit_report"], indent=2, ensure_ascii=False), encoding="utf-8"
    )

    summary_2325 = res["metrics_df"][
        (res["metrics_df"]["eval_period"] == "2023-2025") & (res["metrics_df"]["horizon"].isin([1, 3, 6]))
    ][["horizon", "model_name", "mae", "rmse", "mape", "mase_vs_naive_h"]]
    print("MULTI-HORIZON DIRECT SUMMARY (2023-2025, h=1,3,6):")
    print(summary_2325.to_string(index=False))

    comp_36 = res["comparison_df"][
        (res["comparison_df"]["eval_period"] == "2023-2025") & (res["comparison_df"]["horizon"].isin([3, 6]))
    ][["horizon", "model_name", "direct_mae", "recursive_mae", "delta_mae_rec_minus_dir", "winner"]]
    print("\nDIRECT VS RECURSIVE COMPARISON (2023-2025, h=3,6):")
    print(comp_36.to_string(index=False))
    print(f"DQ19_MULTI_HORIZON: {res['audit_report']['overall_status']} -> {out_dir}")
    return 0 if res["audit_report"]["overall_status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
