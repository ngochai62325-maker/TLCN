"""CLI chạy thực nghiệm độ ổn định đa hạt giống (Multi-seed) cho 5 mô hình dự báo giá gạo."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
for p in (ROOT, ROOT / "src"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

DEFAULT_RAW_CSV = ROOT / "exports" / "forecast" / "gold_prices_monthly.csv"
DEFAULT_MART_CSV = ROOT / "exports" / "forecast" / "forecasting_mart.csv"
DEFAULT_BASELINE_DIR = ROOT / "exports" / "forecast"
DEFAULT_OUT_DIR = ROOT / "exports" / "forecast" / "multi_seed"


def _fmt_mean_std(mean: float, std: float, is_stochastic: bool, decimals: int = 2) -> str:
    if not is_stochastic:
        return f"{mean:.{decimals}f} ± {'0.' + '0' * decimals}"
    return f"{mean:.{decimals}f} ± {std:.{decimals}f}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-csv", type=Path, default=DEFAULT_RAW_CSV)
    parser.add_argument("--mart-csv", type=Path, default=DEFAULT_MART_CSV)
    parser.add_argument("--baseline-dir", type=Path, default=DEFAULT_BASELINE_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--seeds", default="42,7,13,21,99")
    parser.add_argument("--horizons", default="1,2,3,4,5,6")
    parser.add_argument("--n-splits", type=int, default=5)
    parser.add_argument("--workers", type=int, default=5)
    args = parser.parse_args(argv)

    import pandas as pd
    from forecasting.multi_seed import run_multi_seed_pipeline

    seeds = tuple(int(x.strip()) for x in args.seeds.split(",") if x.strip())
    horizons = tuple(int(x.strip()) for x in args.horizons.split(",") if x.strip())

    raw_df = pd.read_csv(args.raw_csv)
    mart_df = pd.read_csv(args.mart_csv)

    t0 = time.perf_counter()
    res = run_multi_seed_pipeline(
        mart_df=mart_df,
        raw_df=raw_df,
        seeds=seeds,
        horizons=horizons,
        n_splits=args.n_splits,
        max_workers=args.workers,
        baseline_dir=args.baseline_dir,
    )
    elapsed = time.perf_counter() - t0
    res["report"]["elapsed_seconds"] = round(elapsed, 2)

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    res["runs_1step_df"].to_csv(out_dir / "multi_seed_1step_runs.csv", index=False)
    res["summary_1step_df"].to_csv(out_dir / "multi_seed_1step_summary.csv", index=False)
    res["runs_mh_df"].to_csv(out_dir / "multi_seed_mh_runs.csv", index=False)
    res["summary_mh_df"].to_csv(out_dir / "multi_seed_mh_summary.csv", index=False)
    (out_dir / "multi_seed_report.json").write_text(
        json.dumps(res["report"], indent=2, ensure_ascii=False), encoding="utf-8"
    )

    s1 = res["summary_1step_df"]
    if not s1.empty:
        print(f"\nMULTI-SEED 1-STEP SUMMARY (seeds={list(seeds)}, {elapsed:.1f}s):")
        display_rows = [
            {
                "eval_period": r["eval_period"],
                "model_name": r["model_name"],
                "mae_mean_std": _fmt_mean_std(r["mae_mean"], r["mae_std"], r["is_stochastic"]),
                "rmse_mean_std": _fmt_mean_std(r["rmse_mean"], r["rmse_std"], r["is_stochastic"]),
                "mape_mean_std": _fmt_mean_std(r["mape_mean"], r["mape_std"], r["is_stochastic"]),
                "mae_cv_pct": f"{r['mae_cv_pct']:.2f}%",
                "mae_seed42": f"{r['mae_seed42']:.2f}",
            }
            for _, r in s1.iterrows()
        ]
        print(pd.DataFrame(display_rows).to_string(index=False))

    smh = res["summary_mh_df"]
    mh_2325 = smh[(smh["eval_period"] == "2023-2025") & (smh["horizon"].isin([1, 3, 6]))]
    if not mh_2325.empty:
        print("\nMULTI-SEED MULTI-HORIZON SUMMARY (2023-2025, h=1,3,6):")
        rows = []
        for h in sorted(mh_2325["horizon"].unique()):
            for m in ("naive", "sarima", "xgb_base", "xgb_competitor", "sarimax_exog"):
                d_row = mh_2325[(mh_2325["horizon"] == h) & (mh_2325["model_name"] == m) & (mh_2325["strategy"] == "direct")]
                r_row = mh_2325[(mh_2325["horizon"] == h) & (mh_2325["model_name"] == m) & (mh_2325["strategy"] == "recursive")]
                if d_row.empty or r_row.empty:
                    continue
                dr, rr = d_row.iloc[0], r_row.iloc[0]
                rows.append({
                    "horizon": int(h),
                    "model_name": m,
                    "direct_mae": _fmt_mean_std(dr["mae_mean"], dr["mae_std"], dr["is_stochastic"]),
                    "rec_mae": _fmt_mean_std(rr["mae_mean"], rr["mae_std"], rr["is_stochastic"]),
                    "rec_rmse": _fmt_mean_std(rr["rmse_mean"], rr["rmse_std"], rr["is_stochastic"]),
                    "rec_mase": _fmt_mean_std(rr["mase_vs_naive_h_mean"], rr["mase_vs_naive_h_std"], rr["is_stochastic"], decimals=3),
                })
        print(pd.DataFrame(rows).to_string(index=False))

    print(
        f"\nSEED42_REGRESSION: {res['report']['baseline_regression_status']} "
        f"(max_diff={res['report']['baseline_regression_max_diff']}) -> {out_dir}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
