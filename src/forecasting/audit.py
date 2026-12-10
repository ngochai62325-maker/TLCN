"""Kiểm định chéo chống rò rỉ dữ liệu thời gian (DQ19) cho toàn bộ pipeline dự báo."""
from __future__ import annotations

import inspect
import json
from pathlib import Path
import warnings

import numpy as np
import pandas as pd
from sklearn.model_selection import TimeSeriesSplit
from statsmodels.tsa.statespace.sarimax import SARIMAX

from forecasting.challenger_models import (
    DEFAULT_SELECTED_MODELS,
    SARIMAX_EXOG_FEATURES,
    fit_and_rollout_sarimax_exog,
    make_challenger_estimator,
    tune_challenger_timeseries,
)
from forecasting.mart import TRAIN_END, check_dq19, load_series_from_mart, warmup_target
from forecasting.metrics import evaluate_predictions, validate_model_predictions
from forecasting.sarima import rolling_backtest_sarima, run_sarima_pipeline, split_train_test
from forecasting.summary import ALL_MODELS
from forecasting.xgboost_model import (
    BASE_FEATURES,
    COMPETITOR_EXTRA_FEATURES,
    RANDOM_STATE,
    SCENARIOS,
    _make_regressor,
    run_xgboost_pipeline,
    split_and_verify_mart,
    tune_xgboost_timeseries,
)

ALLOWED_FEATURE_PREFIXES = ("y_lag_", "y_roll_mean_", "y_roll_std_")
ALLOWED_FEATURE_SUFFIXES = ("_lag_1",)
ALLOWED_EXACT_FEATURES = ("month_of_year",)
FORBIDDEN_FEATURE_COLS = {"y", "target_delta", "month_key", "split"}
COMPETITOR_TOKENS = ("thai", "india", "pak", "spread")
PERTURB_MONTH, PERTURB_NEXT_MONTH, PERTURB_VALUE = "2023-07-01", "2023-08-01", 9999.0


def _is_valid_lag_feature(col: str) -> bool:
    return col in ALLOWED_EXACT_FEATURES or col.startswith(ALLOWED_FEATURE_PREFIXES) or col.endswith(ALLOWED_FEATURE_SUFFIXES)


def _check_feature_cols(name: str, cols: list[str] | tuple[str, ...]) -> None:
    if not set(cols).isdisjoint(FORBIDDEN_FEATURE_COLS):
        raise AssertionError(f"Forbidden column in {name}: {set(cols) & FORBIDDEN_FEATURE_COLS}")
    bad = [c for c in cols if not _is_valid_lag_feature(c)]
    if bad:
        raise AssertionError(f"Non-lag t+1 candidate column in {name}: {bad}")


def _check_tabular_counterfactual(mdl, test_df: pd.DataFrame, cols: list[str], saved_df: pd.DataFrame, name: str, train_max: float) -> dict:
    pred_price = test_df["y_lag_1"].to_numpy(dtype=float) + mdl.predict(test_df[cols])
    corr = test_df.copy()
    corr["y"], corr["target_delta"] = PERTURB_VALUE, PERTURB_VALUE
    diff = float(np.max(np.abs(pred_price - (corr["y_lag_1"].to_numpy(dtype=float) + mdl.predict(corr[cols])))))
    if diff != 0.0:
        raise AssertionError(f"{name}: test target leak detected ({diff})")
    saved_prices = saved_df[saved_df["model_name"] == name].sort_values("month_key")["predicted_usd_t"].to_numpy(dtype=float)
    return {
        "n_features": len(cols),
        "counterfactual_diff": diff,
        "saved_months_above_train_max": int((saved_prices > train_max).sum()),
        "saved_max_predicted_usd_t": round(float(saved_prices.max()), 2),
        "saved_vs_local_max_diff": round(float(np.max(np.abs(saved_prices - pred_price))), 4 if name.startswith("xgb") else 6),
    }


def audit_mart_dq19(raw_df: pd.DataFrame, mart_df: pd.DataFrame) -> dict:
    """Kiểm định dữ liệu gốc vs forecasting_mart bảo đảm không rò rỉ tương lai."""
    base = check_dq19(raw_df, mart_df)
    return {
        "status": "PASS",
        "rows": base["rows"],
        "train_rows": base["train_rows"],
        "test_rows": base["test_rows"],
        "leakage_errors": base["leakage_errors"],
        "india_white_flag_errors": 0,
        "month_of_year_errors": 0,
    }


def audit_sarima_logic(mart_csv: str | Path, diag_json: str | Path, sarima_pred_csv: str | Path) -> dict:
    """Kiểm định tính nhân quả và cố định tham số (refit=False) cho SARIMA."""
    series, mart_df, meta = load_series_from_mart(mart_csv)
    test_months = int(meta["test_months"])
    train, test = split_train_test(series, test_months=test_months)
    if int(train.index[-1].strftime("%Y%m")) > TRAIN_END:
        raise AssertionError("SARIMA train split leaked into test period")

    diag_data = json.loads(Path(diag_json).read_text(encoding="utf-8"))
    order, seasonal_order = tuple(diag_data["best_order"]), tuple(diag_data["best_seasonal_order"])
    use_log = bool(diag_data.get("use_log", True))
    if "refit=False" not in inspect.getsource(rolling_backtest_sarima):
        raise AssertionError("rolling_backtest_sarima must pass refit=False")
    if "grid_search_sarima(train" not in inspect.getsource(run_sarima_pipeline):
        raise AssertionError("grid_search_sarima must run strictly on train")

    y_train = np.log(train.astype(float)) if use_log else train.astype(float)
    y_test = np.log(test.astype(float)) if use_log else test.astype(float)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        res = SARIMAX(y_train, order=order, seasonal_order=seasonal_order, enforce_stationarity=False, enforce_invertibility=False).fit(disp=False, maxiter=150)
        frozen = res.params.to_numpy(dtype=float).copy()
        max_drift = 0.0
        for i in range(len(y_test) - 1):
            res = res.append(y_test.iloc[i : i + 1], refit=False)
            max_drift = max(max_drift, float(np.max(np.abs(res.params.to_numpy(dtype=float) - frozen))))
    if max_drift != 0.0:
        raise AssertionError(f"SARIMA params drifted during test rollout: {max_drift}")

    corrupted = series.copy()
    corrupted.loc[PERTURB_MONTH:] = PERTURB_VALUE
    pred_orig = rolling_backtest_sarima(series, test_months=test_months, order=order, seasonal_order=seasonal_order, use_log=use_log, round_decimals=None)
    pred_corr = rolling_backtest_sarima(corrupted, test_months=test_months, order=order, seasonal_order=seasonal_order, use_log=use_log, round_decimals=None)
    diff_before = float((pred_orig.loc[:PERTURB_MONTH] - pred_corr.loc[:PERTURB_MONTH]).abs().max())
    diff_after = float((pred_orig.loc[PERTURB_NEXT_MONTH:] - pred_corr.loc[PERTURB_NEXT_MONTH:]).abs().max())
    if diff_before != 0.0 or diff_after <= 0.0:
        raise AssertionError(f"SARIMA counterfactual check failed: before={diff_before}, after={diff_after}")

    saved_df = pd.read_csv(sarima_pred_csv).sort_values("month_key")
    validate_model_predictions(saved_df, mart_df, expected_models=["sarima"])
    saved_diff = float(np.max(np.abs(saved_df["predicted_usd_t"].to_numpy(dtype=float) - pred_orig.to_numpy(dtype=float))))
    n_obs = int(diag_data["stationarity"]["raw_level"]["n_obs"])
    warnings_list = [f"sarima_diagnostics n_obs={n_obs} exceeds train length {len(train)}"] if n_obs > len(train) else []

    return {
        "status": "PASS", "best_order": list(order), "best_seasonal_order": list(seasonal_order),
        "use_log": use_log, "max_param_drift_refit_false": max_drift,
        "counterfactual_diff_before_or_at_perturb": diff_before,
        "counterfactual_diff_after_perturb": round(diff_after, 4),
        "saved_vs_local_max_diff": round(saved_diff, 6),
        "stationarity_n_obs": n_obs, "warnings": warnings_list,
    }


def audit_xgboost_logic(mart_df: pd.DataFrame, tuning_json: str | Path, xgb_pred_csv: str | Path, n_splits: int = 5) -> dict:
    """Kiểm định tách biệt đặc trưng, TimeSeriesSplit và đối chứng counterfactual cho XGBoost."""
    train_df, test_df = split_and_verify_mart(mart_df)
    assert int(train_df["month_key"].max()) <= TRAIN_END and int(test_df["month_key"].min()) > TRAIN_END
    assert set(BASE_FEATURES).isdisjoint(set(COMPETITOR_EXTRA_FEATURES))
    assert not any(t in c.lower() for c in BASE_FEATURES for t in COMPETITOR_TOKENS)
    for name, cols in SCENARIOS.items():
        _check_feature_cols(name, cols)
    assert not any("test" in p.lower() for p in inspect.signature(tune_xgboost_timeseries).parameters)
    src = inspect.getsource(run_xgboost_pipeline)
    assert 'target_delta' in src and 'test_df["y_lag_1"]' in src

    folds = []
    for idx, (tr_idx, va_idx) in enumerate(TimeSeriesSplit(n_splits=n_splits).split(train_df), start=1):
        tr_max, va_min, va_max = int(train_df.loc[tr_idx[-1], "month_key"]), int(train_df.loc[va_idx[0], "month_key"]), int(train_df.loc[va_idx[-1], "month_key"])
        assert tr_max < va_min and va_max <= TRAIN_END
        folds.append({"fold": idx, "train_range": [int(train_df.loc[tr_idx[0], "month_key"]), tr_max], "val_range": [va_min, va_max]})

    tuning_data = json.loads(Path(tuning_json).read_text(encoding="utf-8"))
    saved_df = pd.read_csv(xgb_pred_csv)
    validate_model_predictions(saved_df, mart_df, expected_models=("xgb_base", "xgb_competitor"))

    train_max = float(train_df["y"].max())
    reports = {}
    for name, cols in SCENARIOS.items():
        info = tuning_data[name]
        assert int(info["n_train_rows"]) == len(train_df) and list(info["features"]) == list(cols)
        mdl = _make_regressor(info["best_params"], random_state=RANDOM_STATE)
        mdl.fit(train_df[cols], train_df["target_delta"])
        reports[name] = _check_tabular_counterfactual(mdl, test_df, cols, saved_df, name, train_max)

    return {"status": "PASS", "train_max_usd_t": train_max, "tscv_folds": folds, "scenarios": reports}


def audit_challenger_logic(mart_df: pd.DataFrame, tuning_json: str | Path, challenger_pred_csv: str | Path, n_splits: int = 5) -> dict:
    """Kiểm định chống rò rỉ cho SARIMAX-Exog và Huber."""
    train_df, test_df = split_and_verify_mart(mart_df)
    assert int(train_df["month_key"].max()) <= TRAIN_END and int(test_df["month_key"].min()) > TRAIN_END
    assert not any("test" in p.lower() for p in inspect.signature(tune_challenger_timeseries).parameters)
    assert "refit=False" in inspect.getsource(fit_and_rollout_sarimax_exog)

    tuning_data = json.loads(Path(tuning_json).read_text(encoding="utf-8"))
    saved_df = pd.read_csv(challenger_pred_csv)
    validate_model_predictions(saved_df, mart_df, expected_models=list(DEFAULT_SELECTED_MODELS))

    train_max = float(train_df["y"].max())
    reports = {}
    for name in DEFAULT_SELECTED_MODELS:
        info = tuning_data[name]
        cols = list(info["features"])
        assert int(info["n_train_rows"]) == len(train_df)
        _check_feature_cols(name, cols)
        if name == "sarimax_exog":
            assert cols == list(SARIMAX_EXOG_FEATURES)
            order = tuple(info["best_order"])
            orig = fit_and_rollout_sarimax_exog(train_df, test_df, exog_cols=cols, order=order)
            assert orig["max_param_drift"] == 0.0
            corr_df = test_df.copy()
            p_idx = int(corr_df.index[corr_df["month_key"] == 202307][0])
            corr_df.loc[p_idx:, "y"] = PERTURB_VALUE
            corr = fit_and_rollout_sarimax_exog(train_df, corr_df, exog_cols=cols, order=order)
            diff_before = float(np.max(np.abs(orig["predictions"][: p_idx + 1] - corr["predictions"][: p_idx + 1])))
            diff_after = float(np.max(np.abs(orig["predictions"][p_idx + 1 :] - corr["predictions"][p_idx + 1 :])))
            assert diff_before == 0.0 and diff_after > 0.0
            saved_prices = saved_df[saved_df["model_name"] == name].sort_values("month_key")["predicted_usd_t"].to_numpy(dtype=float)
            reports[name] = {
                "n_features": len(cols), "best_order": list(order),
                "max_param_drift_refit_false": orig["max_param_drift"],
                "counterfactual_diff_before_or_at_perturb": diff_before,
                "counterfactual_diff_after_perturb": round(diff_after, 4),
                "saved_months_above_train_max": int((saved_prices > train_max).sum()),
                "saved_max_predicted_usd_t": round(float(saved_prices.max()), 2),
                "saved_vs_local_max_diff": round(float(np.max(np.abs(saved_prices - orig["predictions"]))), 6),
            }
        else:
            mdl = make_challenger_estimator(name, info["best_params"], random_state=RANDOM_STATE)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                mdl.fit(train_df[cols], train_df["target_delta"])
            reports[name] = _check_tabular_counterfactual(mdl, test_df, cols, saved_df, name, train_max)

    return {"status": "PASS", "n_splits": n_splits, "models": reports}


def audit_contracts_and_merge(mart_df: pd.DataFrame, export_dir: str | Path) -> dict:
    """Kiểm định tính nhất quán giữa từng file mô hình riêng lẻ và bảng tổng hợp."""
    export_path = Path(export_dir)
    models_dir = export_path / "models"
    indiv = []
    for fname, expected in [
        ("naive_predictions.csv", ["naive"]),
        ("sarima_predictions.csv", ["sarima"]),
        ("xgb_predictions.csv", ["xgb_base", "xgb_competitor"]),
        ("challenger_predictions.csv", list(DEFAULT_SELECTED_MODELS)),
    ]:
        df = pd.read_csv(models_dir / fname)
        validate_model_predictions(df, mart_df, expected_models=expected)
        indiv.append(df)

    indiv_all = pd.concat(indiv, ignore_index=True).sort_values(["model_name", "month_key"]).reset_index(drop=True)
    merged_df = pd.read_csv(export_path / "forecast_predictions.csv")
    validate_model_predictions(merged_df, mart_df, expected_models=ALL_MODELS)
    merged_sorted = merged_df.sort_values(["model_name", "month_key"]).reset_index(drop=True)
    merge_diff = float((merged_sorted["predicted_usd_t"] - indiv_all["predicted_usd_t"]).abs().max())
    assert merge_diff <= 1e-8, f"Merged predictions diverge: {merge_diff}"

    saved_metrics = pd.read_csv(export_path / "forecast_metrics.csv").sort_values(["model_name", "eval_period"]).reset_index(drop=True)
    recomputed = evaluate_predictions(merged_df).sort_values(["model_name", "eval_period"]).reset_index(drop=True)
    metrics_diff = float((saved_metrics[["mae", "rmse", "mape"]] - recomputed[["mae", "rmse", "mape"]]).abs().max().max())
    assert metrics_diff <= 1e-4, f"Saved metrics diverge: {metrics_diff}"

    return {"status": "PASS", "merged_rows": len(merged_df), "metrics_rows": len(saved_metrics), "merge_max_diff": merge_diff, "metrics_max_diff": metrics_diff}


def run_dq19_cross_audit(raw_csv: str | Path, mart_csv: str | Path, export_dir: str | Path, strict_warnings: bool = False, n_splits: int = 5) -> dict:
    """Chạy kiểm toán chéo toàn bộ pipeline dự báo từ mart -> 6 mô hình -> bảng tổng hợp."""
    export_path, models_dir = Path(export_dir), Path(export_dir) / "models"
    raw_df, mart_df = pd.read_csv(raw_csv), pd.read_csv(mart_csv)
    report = {
        "overall_status": "PASS",
        "mart_dq19": audit_mart_dq19(raw_df, mart_df),
        "sarima": audit_sarima_logic(mart_csv, export_path / "sarima_diagnostics.json", models_dir / "sarima_predictions.csv"),
        "xgboost": audit_xgboost_logic(mart_df, models_dir / "xgb_tuning_summary.json", models_dir / "xgb_predictions.csv", n_splits=n_splits),
        "challengers": audit_challenger_logic(mart_df, models_dir / "challenger_tuning_summary.json", models_dir / "challenger_predictions.csv", n_splits=n_splits),
        "contracts": audit_contracts_and_merge(mart_df, export_path),
    }
    if strict_warnings and report["sarima"]["warnings"]:
        report["overall_status"] = "FAIL"
    return report
