#!/usr/bin/env python3
"""CLI huấn luyện, backtest cuốn chiếu 1 bước và xuất kết quả mô hình SARIMA."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

DEFAULT_OUT_DIR = ROOT / "exports" / "forecast"
DEFAULT_MART_CSV = DEFAULT_OUT_DIR / "forecasting_mart.csv"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mart-csv", type=Path, default=DEFAULT_MART_CSV)
    parser.add_argument("--horizon", type=int, default=12)
    parser.add_argument("--no-log", action="store_true")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUT_DIR)
    args = parser.parse_args(argv)

    from forecasting.mart import load_series_from_mart
    from forecasting.metrics import build_prediction_frame, evaluate_predictions, validate_model_predictions
    from forecasting.sarima import rolling_backtest_sarima, run_sarima_pipeline
    from forecasting.summary import upsert_forecast_metrics, upsert_forecast_predictions

    use_log = not args.no_log
    out_dir = Path(args.output_dir)
    models_dir = out_dir / "models"
    out_dir.mkdir(parents=True, exist_ok=True)
    models_dir.mkdir(parents=True, exist_ok=True)

    series, mart_df, meta = load_series_from_mart(args.mart_csv)
    test_months = meta["test_months"]
    result = run_sarima_pipeline(series, test_months=test_months, horizon=args.horizon, use_log=use_log)

    rolling_raw = rolling_backtest_sarima(
        series, test_months=test_months, order=result["best_order"],
        seasonal_order=result["best_seasonal_order"], use_log=use_log, round_decimals=None,
    )
    test_series = result["test"]
    sarima_pred_df = build_prediction_frame(
        month_key=[int(dt.strftime("%Y%m")) for dt in test_series.index],
        model_name="sarima",
        actual_usd_t=test_series.to_numpy(dtype=float),
        predicted_usd_t=rolling_raw.to_numpy(dtype=float),
    )
    validate_model_predictions(sarima_pred_df, mart_df, expected_models=["sarima"])
    sarima_metrics_df = evaluate_predictions(sarima_pred_df)

    sarima_pred_df.to_csv(models_dir / "sarima_predictions.csv", index=False)
    sarima_metrics_df.to_csv(models_dir / "sarima_metrics.csv", index=False)
    upsert_forecast_predictions(out_dir / "forecast_predictions.csv", sarima_pred_df)
    all_metrics_df = upsert_forecast_metrics(out_dir / "forecast_metrics.csv", sarima_metrics_df)

    fc = result["future_forecast_df"].copy()
    fc["month_start"] = fc["month_start"].dt.strftime("%Y-%m-%d")
    diag_payload = {
        "metadata": meta,
        "model_name": "sarima",
        "best_order": list(result["best_order"]),
        "best_seasonal_order": list(result["best_seasonal_order"]),
        "use_log": use_log,
        "stationarity": result["stationarity"],
        "rolling_1step_metrics": result["rolling_1step_metrics"],
        "static_multistep_metrics": result["sarima_metrics"],
        "seasonal_naive_metrics": result["seasonal_naive_metrics"],
        "eval_periods_metrics": sarima_metrics_df.to_dict("records"),
        "train_diagnostics": {k: v for k, v in result["backtest_diagnostics"].items() if k != "fitted_result"},
        "full_series_diagnostics": {k: v for k, v in result["full_diagnostics"].items() if k != "fitted_result"},
        "top_5_candidates": [
            {"order": list(r["order"]), "seasonal_order": list(r["seasonal_order"]), "AIC": float(r["AIC"]), "BIC": float(r["BIC"])}
            for r in result["grid_search"]["top_5"].to_dict("records")
        ],
        "future_forecast_2026": fc.to_dict("records"),
    }
    (out_dir / "sarima_diagnostics.json").write_text(json.dumps(diag_payload, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"SARIMA{result['best_order']}x{result['best_seasonal_order']} (use_log={use_log})")
    print(all_metrics_df.to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
