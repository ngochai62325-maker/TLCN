"""Dự báo đa chân trời (h = 1..6 tháng) cho 5 mô hình theo chuẩn chống rò rỉ DQ19."""
from __future__ import annotations

import warnings
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.model_selection import TimeSeriesSplit
from sklearn.preprocessing import StandardScaler
from statsmodels.tsa.statespace.sarimax import SARIMAX

from forecasting.challenger_models import SARIMAX_EXOG_FEATURES, SARIMAX_EXOG_ORDERS
from forecasting.mart import LAGS, TRAIN_END, WINDOWS, build_mart, warmup_target
from forecasting.metrics import EVAL_PERIODS, compute_error_metrics
from forecasting.sarima import grid_search_sarima, split_train_test
from forecasting.summary import MODEL_STYLES, SHOCK_SPAN
from forecasting.xgboost_model import (
    BASE_FEATURES,
    COMPETITOR_EXTRA_FEATURES,
    COMPETITOR_FEATURES,
    RANDOM_STATE,
    _make_regressor,
    extract_feature_importance,
    tune_xgboost_timeseries,
)

DEFAULT_HORIZONS = (1, 2, 3, 4, 5, 6)
KEY_HORIZONS = (1, 3, 6)
ALL_MODELS = ("naive", "sarima", "xgb_base", "xgb_competitor", "sarimax_exog")
FUTURE_ORIGIN = 202512

MH_PREDICTION_COLUMNS = [
    "horizon",
    "origin_month_key",
    "month_key",
    "model_name",
    "split",
    "actual_usd_t",
    "predicted_usd_t",
    "lower_95",
    "upper_95",
    "error_usd_t",
    "abs_pct_error",
]
FUTURE_COLUMNS = [
    "horizon",
    "origin_month_key",
    "month_key",
    "month_start",
    "model_name",
    "predicted_usd_t",
    "lower_95",
    "upper_95",
    "pi_method",
]

FEATURE_COLS_20 = list(COMPETITOR_FEATURES)


def shift_month_key(month_key: int, months: int) -> int:
    """Dịch month_key YYYYMM theo số tháng âm hoặc dương."""
    dt = pd.Timestamp(f"{int(month_key)}01") + pd.DateOffset(months=months)
    return int(dt.strftime("%Y%m"))


def build_horizon_dataset(mart_df: pd.DataFrame, horizon: int) -> pd.DataFrame:
    """Tạo bảng dữ liệu dự báo trực tiếp ở chân trời h (chỉ dùng thông tin tại origin <= t - h)."""
    if horizon < 1:
        raise ValueError(f"horizon phải >= 1, nhận được {horizon}")
    df = mart_df.sort_values("month_key").reset_index(drop=True)
    if len(df) <= horizon:
        raise ValueError(f"Độ dài mart ({len(df)}) không đủ cho horizon={horizon}")

    shift = horizon - 1
    target_df = df.iloc[shift:].reset_index(drop=True)
    origin_df = df.iloc[: len(df) - shift].reset_index(drop=True)

    out = pd.DataFrame()
    out["horizon"] = np.full(len(target_df), int(horizon), dtype="int64")
    out["month_key"] = target_df["month_key"].astype("int64")
    out["origin_month_key"] = [shift_month_key(int(mk), -horizon) for mk in out["month_key"]]
    out["split"] = target_df["split"].astype(str)
    out["y"] = target_df["y"].to_numpy(dtype=float)
    out["y_anchor"] = origin_df["y_lag_1"].to_numpy(dtype=float)
    out["target_delta_h"] = out["y"] - out["y_anchor"]

    for col in FEATURE_COLS_20:
        if col == "month_of_year":
            out[col] = (out["month_key"] % 100).astype("int64")
        else:
            out[col] = origin_df[col].to_numpy(dtype=float)
    return out


def build_future_origin_features(raw_df: pd.DataFrame, horizon: int, origin_month_key: int = FUTURE_ORIGIN) -> pd.DataFrame:
    """Xây dựng 1 dòng đặc trưng tại origin (2025-12) để dự báo trực tiếp t + h (2026-01..2026-06)."""
    if horizon < 1:
        raise ValueError(f"horizon phải >= 1, nhận được {horizon}")
    df, y_w = warmup_target(raw_df)
    if int(df.index[-1]) != int(origin_month_key):
        raise ValueError(f"raw_df kết thúc ở {df.index[-1]}, không khớp origin={origin_month_key}")

    target_mk = shift_month_key(origin_month_key, horizon)
    last_row = df.loc[origin_month_key]
    y_last = float(y_w.loc[origin_month_key])

    row: dict[str, float | int] = {
        "horizon": int(horizon),
        "origin_month_key": int(origin_month_key),
        "month_key": int(target_mk),
        "y_anchor": y_last,
    }
    for k in LAGS:
        row[f"y_lag_{k}"] = float(y_w.iloc[-k])
    for w in WINDOWS:
        row[f"y_roll_mean_{w}"] = float(y_w.iloc[-w:].mean())
        row[f"y_roll_std_{w}"] = float(y_w.iloc[-w:].std())
    row["month_of_year"] = int(target_mk % 100)
    row["urea_lag_1"] = float(last_row["wb_urea_usd_t"])
    row["crude_oil_lag_1"] = float(last_row["wb_crude_oil_usd_bbl"])
    row["thai5_lag_1"] = float(last_row["usda_thai5_usd_t"])
    row["india_parb_lag_1"] = float(last_row["usda_india_parb5_usd_t"]) if pd.notna(last_row["usda_india_parb5_usd_t"]) else np.nan
    row["pak5_lag_1"] = float(last_row["usda_pak5_usd_t"]) if pd.notna(last_row["usda_pak5_usd_t"]) else np.nan
    row["india_white_quote_missing_lag_1"] = int(pd.isna(last_row["usda_india_broken5_usd_t"]))
    row["india_parb_missing_lag_1"] = int(pd.isna(last_row["usda_india_parb5_usd_t"]))
    row["pak5_missing_lag_1"] = int(pd.isna(last_row["usda_pak5_usd_t"]))
    row["spread_vn_thai_lag_1"] = y_last - float(last_row["usda_thai5_usd_t"])
    row["spread_vn_india_lag_1"] = (
        y_last - float(last_row["usda_india_parb5_usd_t"]) if pd.notna(last_row["usda_india_parb5_usd_t"]) else np.nan
    )
    return pd.DataFrame([row])


def _format_mh_predictions(
    horizon: int,
    origin_month_key,
    month_key,
    model_name: str,
    actual_usd_t,
    predicted_usd_t,
    lower_95=None,
    upper_95=None,
    split: str = "test",
) -> pd.DataFrame:
    actual_arr = np.asarray(actual_usd_t, dtype=float)
    pred_arr = np.asarray(predicted_usd_t, dtype=float)
    err = actual_arr - pred_arr
    lo = np.full_like(pred_arr, np.nan) if lower_95 is None else np.asarray(lower_95, dtype=float)
    hi = np.full_like(pred_arr, np.nan) if upper_95 is None else np.asarray(upper_95, dtype=float)
    df = pd.DataFrame({
        "horizon": int(horizon),
        "origin_month_key": np.asarray(origin_month_key, dtype="int64"),
        "month_key": np.asarray(month_key, dtype="int64"),
        "model_name": model_name,
        "split": split,
        "actual_usd_t": actual_arr,
        "predicted_usd_t": pred_arr,
        "lower_95": lo,
        "upper_95": hi,
        "error_usd_t": err,
        "abs_pct_error": np.abs(err / actual_arr) * 100.0,
    })
    return df[MH_PREDICTION_COLUMNS].sort_values("month_key").reset_index(drop=True)


def _run_naive_multi_horizon(
    mart_df: pd.DataFrame,
    raw_df: pd.DataFrame,
    horizons: tuple[int, ...],
) -> tuple[list[pd.DataFrame], dict]:
    pred_frames = []
    future_preds: dict[int, dict[str, float]] = {}
    _, y_w = warmup_target(raw_df)
    y_origin = float(y_w.loc[FUTURE_ORIGIN])

    for h in horizons:
        h_df = build_horizon_dataset(mart_df, h)
        test_df = h_df[h_df["split"] == "test"].reset_index(drop=True)
        pred_frames.append(_format_mh_predictions(
            horizon=h,
            origin_month_key=test_df["origin_month_key"],
            month_key=test_df["month_key"],
            model_name="naive",
            actual_usd_t=test_df["y"],
            predicted_usd_t=test_df["y_anchor"],
        ))
        future_preds[h] = {
            "predicted_usd_t": y_origin,
            "lower_95": np.nan,
            "upper_95": np.nan,
            "pi_method": "empirical_backtest_rmse_95",
        }
    return pred_frames, future_preds


def _sarimax_frozen_forecast(
    y_prefix: np.ndarray,
    order: tuple[int, int, int],
    seasonal_order: tuple[int, int, int, int],
    frozen_params: np.ndarray,
    steps: int,
    exog_prefix: np.ndarray | None = None,
    exog_future: np.ndarray | None = None,
) -> tuple[float, float, float, float]:
    """Áp tham số đã đóng băng lên tiền tố chuỗi và lấy dự báo tại bước h (chỉ số steps-1)."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        mod = SARIMAX(
            y_prefix,
            exog=exog_prefix,
            order=order,
            seasonal_order=seasonal_order,
            enforce_stationarity=False,
            enforce_invertibility=False,
        )
        res = mod.filter(frozen_params)
        drift = float(np.max(np.abs(np.asarray(res.params, dtype=float) - frozen_params)))
        fc = res.get_forecast(steps=steps, exog=exog_future)
        mean_arr = np.asarray(fc.predicted_mean, dtype=float)
        ci_arr = np.asarray(fc.conf_int(alpha=0.05), dtype=float)
    point = float(np.exp(mean_arr[-1]))
    lower = float(np.exp(ci_arr[-1, 0]))
    upper = float(np.exp(ci_arr[-1, 1]))
    return point, lower, upper, drift


def _run_sarima_multi_horizon(
    mart_df: pd.DataFrame,
    horizons: tuple[int, ...],
    use_log: bool = True,
) -> tuple[list[pd.DataFrame], dict[int, dict[str, float]], dict]:
    df = mart_df.sort_values("month_key").reset_index(drop=True)
    idx = pd.to_datetime(df["month_key"].astype(str), format="%Y%m")
    series = pd.Series(df["y"].to_numpy(dtype=float), index=idx)
    series.index.freq = "MS"

    test_months = int((df["split"] == "test").sum())
    train_s, _ = split_train_test(series, test_months=test_months)
    search = grid_search_sarima(train_s, use_log=use_log)
    best_order, best_seasonal = search["best_order"], search["best_seasonal_order"]

    y_train_vals = np.log(train_s.to_numpy(dtype=float)) if use_log else train_s.to_numpy(dtype=float)
    y_all_vals = np.log(series.to_numpy(dtype=float)) if use_log else series.to_numpy(dtype=float)
    mk_to_pos = {int(mk): pos for pos, mk in enumerate(df["month_key"].astype("int64"))}

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        train_res = SARIMAX(
            y_train_vals,
            order=best_order,
            seasonal_order=best_seasonal,
            enforce_stationarity=False,
            enforce_invertibility=False,
        ).fit(disp=False, maxiter=150)
        frozen_params = np.asarray(train_res.params, dtype=float).copy()

        full_res = SARIMAX(
            y_all_vals,
            order=best_order,
            seasonal_order=best_seasonal,
            enforce_stationarity=False,
            enforce_invertibility=False,
        ).fit(disp=False, maxiter=150)
        max_h = max(horizons)
        full_fc = full_res.get_forecast(steps=max_h)
        full_mean = np.asarray(full_fc.predicted_mean, dtype=float)
        full_ci = np.asarray(full_fc.conf_int(alpha=0.05), dtype=float)

    pred_frames = []
    future_preds: dict[int, dict[str, float]] = {}
    max_drift = 0.0
    test_df = df[df["split"] == "test"].reset_index(drop=True)

    for h in horizons:
        preds, lows, highs, origins = [], [], [], []
        for mk in test_df["month_key"].astype("int64"):
            origin_mk = shift_month_key(int(mk), -h)
            origin_pos = mk_to_pos[origin_mk]
            y_prefix = y_all_vals[: origin_pos + 1]
            p, lo, hi, drift = _sarimax_frozen_forecast(
                y_prefix=y_prefix,
                order=best_order,
                seasonal_order=best_seasonal,
                frozen_params=frozen_params,
                steps=h,
            )
            max_drift = max(max_drift, drift)
            preds.append(p)
            lows.append(lo)
            highs.append(hi)
            origins.append(origin_mk)

        pred_frames.append(_format_mh_predictions(
            horizon=h,
            origin_month_key=origins,
            month_key=test_df["month_key"],
            model_name="sarima",
            actual_usd_t=test_df["y"],
            predicted_usd_t=preds,
            lower_95=lows,
            upper_95=highs,
        ))
        future_preds[h] = {
            "predicted_usd_t": float(np.exp(full_mean[h - 1])) if use_log else float(full_mean[h - 1]),
            "lower_95": float(np.exp(full_ci[h - 1, 0])) if use_log else float(full_ci[h - 1, 0]),
            "upper_95": float(np.exp(full_ci[h - 1, 1])) if use_log else float(full_ci[h - 1, 1]),
            "pi_method": "analytical_95",
        }

    meta = {
        "best_order": list(best_order),
        "best_seasonal_order": list(best_seasonal),
        "use_log": use_log,
        "train_aic": float(train_res.aic),
        "full_aic": round(float(full_res.aic), 4),
        "max_param_drift": max_drift,
    }
    return pred_frames, future_preds, meta


def _tune_xgb_with_gap(
    X_train: pd.DataFrame,
    y_train_delta: pd.Series,
    horizon: int,
    param_grid: dict | None = None,
    n_splits: int = 5,
    random_state: int = RANDOM_STATE,
) -> dict:
    """TimeSeriesSplit có gap=horizon-1 để loại bỏ chồng lấn giữa target train và origin validation."""
    from forecasting.xgboost_model import DEFAULT_PARAM_GRID, _iter_param_grid

    grid = DEFAULT_PARAM_GRID if param_grid is None else param_grid
    gap = max(0, horizon - 1)
    splits = list(TimeSeriesSplit(n_splits=n_splits, gap=gap).split(X_train))
    best_params, best_cv_rmse, best_cv_mae, n_candidates = None, float("inf"), float("inf"), 0

    for params in _iter_param_grid(grid):
        n_candidates += 1
        rmses, maes = [], []
        for tr_idx, va_idx in splits:
            model = _make_regressor(params, random_state=random_state)
            model.fit(X_train.iloc[tr_idx], y_train_delta.iloc[tr_idx])
            err = y_train_delta.iloc[va_idx].to_numpy(dtype=float) - model.predict(X_train.iloc[va_idx])
            rmses.append(float(np.sqrt(np.mean(err ** 2))))
            maes.append(float(np.mean(np.abs(err))))
        mean_rmse, mean_mae = float(np.mean(rmses)), float(np.mean(maes))
        if mean_rmse < best_cv_rmse:
            best_cv_rmse, best_cv_mae, best_params = mean_rmse, mean_mae, params

    return {
        "best_params": best_params,
        "cv_rmse": round(best_cv_rmse, 4),
        "cv_mae": round(best_cv_mae, 4),
        "n_splits": n_splits,
        "gap": gap,
        "n_candidates": n_candidates,
    }


def _run_xgb_multi_horizon(
    mart_df: pd.DataFrame,
    raw_df: pd.DataFrame,
    horizons: tuple[int, ...],
    param_grid: dict | None = None,
    n_splits: int = 5,
    n_perm_repeats: int = 30,
    random_state: int = RANDOM_STATE,
) -> tuple[list[pd.DataFrame], dict[str, dict[int, dict[str, float]]], list[pd.DataFrame], dict]:
    scenarios = {"xgb_base": BASE_FEATURES, "xgb_competitor": COMPETITOR_FEATURES}
    pred_frames: list[pd.DataFrame] = []
    fi_frames: list[pd.DataFrame] = []
    future_preds: dict[str, dict[int, dict[str, float]]] = {name: {} for name in scenarios}
    tuning_summary: dict[str, dict[str, dict]] = {name: {} for name in scenarios}

    for h in horizons:
        h_df = build_horizon_dataset(mart_df, h)
        train_df = h_df[h_df["split"] == "train"].reset_index(drop=True)
        test_df = h_df[h_df["split"] == "test"].reset_index(drop=True)
        future_row = build_future_origin_features(raw_df, h)

        for model_name, cols in scenarios.items():
            X_train, y_train_d = train_df[cols], train_df["target_delta_h"]
            X_test, y_test_d = test_df[cols], test_df["target_delta_h"]

            if h == 1:
                tune_res = tune_xgboost_timeseries(X_train, y_train_d, param_grid=param_grid, n_splits=n_splits, random_state=random_state)
                tune_res["gap"] = 0
            else:
                tune_res = _tune_xgb_with_gap(X_train, y_train_d, horizon=h, param_grid=param_grid, n_splits=n_splits, random_state=random_state)

            mdl = _make_regressor(tune_res["best_params"], random_state=random_state)
            mdl.fit(X_train, y_train_d)
            y_hat_test = test_df["y_anchor"].to_numpy(dtype=float) + mdl.predict(X_test)
            train_rmse = float(np.sqrt(np.mean((y_train_d.to_numpy(dtype=float) - mdl.predict(X_train)) ** 2)))

            pred_frames.append(_format_mh_predictions(
                horizon=h,
                origin_month_key=test_df["origin_month_key"],
                month_key=test_df["month_key"],
                model_name=model_name,
                actual_usd_t=test_df["y"],
                predicted_usd_t=y_hat_test,
            ))

            if h in KEY_HORIZONS:
                fi_df = extract_feature_importance(
                    mdl, model_name, cols, X_train, y_train_d, X_test, y_test_d,
                    n_repeats=n_perm_repeats, random_state=random_state,
                )
                fi_df.insert(0, "horizon", int(h))
                fi_frames.append(fi_df)

            full_mdl = _make_regressor(tune_res["best_params"], random_state=random_state)
            full_mdl.fit(h_df[cols], h_df["target_delta_h"])
            y_hat_future = float(future_row["y_anchor"].iloc[0] + full_mdl.predict(future_row[cols])[0])
            future_preds[model_name][h] = {
                "predicted_usd_t": y_hat_future,
                "lower_95": np.nan,
                "upper_95": np.nan,
                "pi_method": "empirical_backtest_rmse_95",
            }
            tuning_summary[model_name][f"h{h}"] = {
                "horizon": int(h),
                "n_train_rows": len(train_df),
                "n_test_rows": len(test_df),
                "n_features": len(cols),
                "train_in_sample_rmse": round(train_rmse, 4),
                **tune_res,
            }

    return pred_frames, future_preds, fi_frames, tuning_summary


def _select_sarimax_exog_fit(y_train_log: np.ndarray, ex_train: np.ndarray, maxiter: int = 200):
    best_res, best_order, best_aic = None, None, float("inf")
    for cand in SARIMAX_EXOG_ORDERS:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            try:
                res = SARIMAX(
                    y_train_log,
                    exog=ex_train,
                    order=tuple(cand),
                    enforce_stationarity=False,
                    enforce_invertibility=False,
                ).fit(disp=False, maxiter=maxiter)
                if res.mle_retvals.get("converged", True) and not caught and float(res.aic) < best_aic:
                    best_aic, best_order, best_res = float(res.aic), tuple(cand), res
            except Exception:
                continue
    if best_res is None:
        for cand in SARIMAX_EXOG_ORDERS:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                try:
                    res = SARIMAX(
                        y_train_log,
                        exog=ex_train,
                        order=tuple(cand),
                        enforce_stationarity=False,
                        enforce_invertibility=False,
                    ).fit(disp=False, maxiter=maxiter)
                    if np.isfinite(res.aic) and float(res.aic) < best_aic:
                        best_aic, best_order, best_res = float(res.aic), tuple(cand), res
                except Exception:
                    continue
    if best_res is None:
        raise RuntimeError("No converged SARIMAX-Exog model found")
    return best_res, best_order


def _run_sarimax_exog_multi_horizon(
    mart_df: pd.DataFrame,
    raw_df: pd.DataFrame,
    horizons: tuple[int, ...],
) -> tuple[list[pd.DataFrame], dict[int, dict[str, float]], list[pd.DataFrame], dict]:
    exog_cols = list(SARIMAX_EXOG_FEATURES)
    raw_sorted = raw_df.sort_values("month_key").set_index("month_key")
    pred_frames: list[pd.DataFrame] = []
    fi_frames: list[pd.DataFrame] = []
    future_preds: dict[int, dict[str, float]] = {}
    tuning_summary: dict[str, dict] = {}

    for h in horizons:
        h_df = build_horizon_dataset(mart_df, h)
        train_mask = (h_df["split"] == "train").to_numpy()
        train_df = h_df[train_mask].reset_index(drop=True)
        test_df = h_df[~train_mask].reset_index(drop=True)

        imp = SimpleImputer(strategy="median").fit(train_df[exog_cols])
        sc = StandardScaler().fit(imp.transform(train_df[exog_cols]))
        ex_all = sc.transform(imp.transform(h_df[exog_cols]))
        ex_train = ex_all[train_mask]
        y_all_log = np.log(h_df["y"].to_numpy(dtype=float))
        y_train_log = y_all_log[train_mask]

        best_res, best_order = _select_sarimax_exog_fit(y_train_log, ex_train)
        frozen_params = np.asarray(best_res.params, dtype=float).copy()

        preds, lows, highs = [], [], []
        max_drift = 0.0
        test_positions = np.flatnonzero(~train_mask)
        for pos in test_positions:
            origin_pos = int(pos - h)
            y_prefix = y_all_log[: origin_pos + 1]
            ex_prefix = ex_all[: origin_pos + 1]
            ex_future = ex_all[origin_pos + 1 : pos + 1]
            p, lo, hi, drift = _sarimax_frozen_forecast(
                y_prefix=y_prefix,
                order=best_order,
                seasonal_order=(0, 0, 0, 0),
                frozen_params=frozen_params,
                steps=h,
                exog_prefix=ex_prefix,
                exog_future=ex_future,
            )
            max_drift = max(max_drift, drift)
            preds.append(p)
            lows.append(lo)
            highs.append(hi)

        pred_frames.append(_format_mh_predictions(
            horizon=h,
            origin_month_key=test_df["origin_month_key"],
            month_key=test_df["month_key"],
            model_name="sarimax_exog",
            actual_usd_t=test_df["y"],
            predicted_usd_t=preds,
            lower_95=lows,
            upper_95=highs,
        ))

        if h in KEY_HORIZONS:
            coefs = {c: float(best_res.params[idx]) for idx, c in enumerate(exog_cols)}
            sigs = np.array([abs(coefs[c]) for c in exog_cols], dtype=float)
            tot = float(sigs.sum())
            shares = (sigs / tot * 100.0) if tot > 0 else np.zeros_like(sigs)
            fi_frames.append(pd.DataFrame([
                {
                    "horizon": int(h),
                    "model_name": "sarimax_exog",
                    "feature": c,
                    "feature_group": "competitor",
                    "gain": round(float(sigs[idx]), 6),
                    "gain_share_pct": round(float(shares[idx]), 4),
                    "perm_train_rmse_mean": 0.0,
                    "perm_train_rmse_std": 0.0,
                    "perm_test_rmse_mean": 0.0,
                    "perm_test_rmse_std": 0.0,
                }
                for idx, c in enumerate(exog_cols)
            ]).sort_values("gain_share_pct", ascending=False).reset_index(drop=True))

        # Full fit 2010..2025 để dự báo 2026-01..2026-06 từ origin 2025-12
        imp_full = SimpleImputer(strategy="median").fit(h_df[exog_cols])
        sc_full = StandardScaler().fit(imp_full.transform(h_df[exog_cols]))
        ex_full = sc_full.transform(imp_full.transform(h_df[exog_cols]))
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            full_res = SARIMAX(
                y_all_log,
                exog=ex_full,
                order=best_order,
                enforce_stationarity=False,
                enforce_invertibility=False,
            ).fit(disp=False, maxiter=200)

        ex_raw_future = pd.DataFrame([
            {
                "thai5_lag_1": float(raw_sorted.loc[shift_month_key(FUTURE_ORIGIN, step - h), "usda_thai5_usd_t"]),
                "pak5_lag_1": raw_sorted.loc[shift_month_key(FUTURE_ORIGIN, step - h), "usda_pak5_usd_t"],
                "india_parb_lag_1": raw_sorted.loc[shift_month_key(FUTURE_ORIGIN, step - h), "usda_india_parb5_usd_t"],
            }
            for step in range(1, h + 1)
        ])
        ex_future_2026 = sc_full.transform(imp_full.transform(ex_raw_future[exog_cols]))
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            fc26 = full_res.get_forecast(steps=h, exog=ex_future_2026)
            m26 = np.asarray(fc26.predicted_mean, dtype=float)
            ci26 = np.asarray(fc26.conf_int(alpha=0.05), dtype=float)

        future_preds[h] = {
            "predicted_usd_t": float(np.exp(m26[-1])),
            "lower_95": float(np.exp(ci26[-1, 0])),
            "upper_95": float(np.exp(ci26[-1, 1])),
            "pi_method": "analytical_95",
        }
        tuning_summary[f"h{h}"] = {
            "horizon": int(h),
            "n_train_rows": len(train_df),
            "n_test_rows": len(test_df),
            "n_features": len(exog_cols),
            "features": exog_cols,
            "best_order": list(best_order),
            "aic": round(float(best_res.aic), 4),
            "bic": round(float(best_res.bic), 4),
            "max_param_drift": max_drift,
            "exog_coefs": {c: round(float(best_res.params[idx]), 6) for idx, c in enumerate(exog_cols)},
        }

    return pred_frames, future_preds, fi_frames, tuning_summary


def _extract_origin_exog(raw_indexed: pd.DataFrame, origin_mk: int) -> dict[str, float | int]:
    """Trích xuất các biến ngoại sinh quan sát tại origin_mk (nghiêm ngặt <= origin_mk)."""
    row = raw_indexed.loc[int(origin_mk)]
    india_parb = float(row["usda_india_parb5_usd_t"]) if pd.notna(row["usda_india_parb5_usd_t"]) else np.nan
    pak5 = float(row["usda_pak5_usd_t"]) if pd.notna(row["usda_pak5_usd_t"]) else np.nan
    return {
        "urea_lag_1": float(row["wb_urea_usd_t"]),
        "crude_oil_lag_1": float(row["wb_crude_oil_usd_bbl"]),
        "thai5_lag_1": float(row["usda_thai5_usd_t"]),
        "india_parb_lag_1": india_parb,
        "pak5_lag_1": pak5,
        "india_white_quote_missing_lag_1": int(pd.isna(row["usda_india_broken5_usd_t"])),
        "india_parb_missing_lag_1": int(pd.isna(row["usda_india_parb5_usd_t"])),
        "pak5_missing_lag_1": int(pd.isna(row["usda_pak5_usd_t"])),
    }


def _build_recursive_step_features(
    y_history: list[float],
    target_mk: int,
    origin_exog: dict[str, float | int],
) -> dict[str, float | int]:
    """Tạo 1 vector 20 đặc trưng cho bước dự báo đệ quy kế tiếp dựa trên lịch sử/dự báo y_history."""
    y_last = float(y_history[-1])
    row: dict[str, float | int] = {}
    for k in LAGS:
        row[f"y_lag_{k}"] = float(y_history[-k])
    for w in WINDOWS:
        win = y_history[-w:]
        row[f"y_roll_mean_{w}"] = float(np.mean(win))
        row[f"y_roll_std_{w}"] = float(np.std(win, ddof=1))
    row["month_of_year"] = int(int(target_mk) % 100)
    row["urea_lag_1"] = origin_exog["urea_lag_1"]
    row["crude_oil_lag_1"] = origin_exog["crude_oil_lag_1"]
    row["thai5_lag_1"] = origin_exog["thai5_lag_1"]
    row["india_parb_lag_1"] = origin_exog["india_parb_lag_1"]
    row["pak5_lag_1"] = origin_exog["pak5_lag_1"]
    row["india_white_quote_missing_lag_1"] = origin_exog["india_white_quote_missing_lag_1"]
    row["india_parb_missing_lag_1"] = origin_exog["india_parb_missing_lag_1"]
    row["pak5_missing_lag_1"] = origin_exog["pak5_missing_lag_1"]
    row["spread_vn_thai_lag_1"] = y_last - float(origin_exog["thai5_lag_1"])
    row["spread_vn_india_lag_1"] = (
        y_last - float(origin_exog["india_parb_lag_1"]) if pd.notna(origin_exog["india_parb_lag_1"]) else np.nan
    )
    return row


def _roll_xgb_recursive(
    mdl,
    cols: list[str],
    y_history_init: list[float],
    origin_mk: int,
    origin_exog: dict[str, float | int],
    steps: int,
) -> list[float]:
    """Dự báo đệ quy 1..steps tháng bằng cách nạp ngược giá dự báo của bước trước."""
    y_hist = list(y_history_init)
    preds: list[float] = []
    for step in range(1, steps + 1):
        target_mk = shift_month_key(origin_mk, step)
        feat = _build_recursive_step_features(y_hist, target_mk, origin_exog)
        X_step = pd.DataFrame([feat], columns=cols)
        delta_hat = float(mdl.predict(X_step)[0])
        y_next = float(y_hist[-1] + delta_hat)
        y_hist.append(y_next)
        preds.append(y_next)
    return preds


def _run_xgb_recursive_multi_horizon(
    mart_df: pd.DataFrame,
    raw_df: pd.DataFrame,
    horizons: tuple[int, ...],
    h1_tuning_summary: dict[str, dict],
    random_state: int = RANDOM_STATE,
) -> tuple[list[pd.DataFrame], dict[str, dict[int, dict[str, float]]]]:
    """Huấn luyện 1 mô hình XGBoost 1-step duy nhất rồi cuộn đệ quy cho h = 1..max(horizons)."""
    scenarios = {"xgb_base": BASE_FEATURES, "xgb_competitor": COMPETITOR_FEATURES}
    h1_df = build_horizon_dataset(mart_df, 1)
    train_h1 = h1_df[h1_df["split"] == "train"].reset_index(drop=True)
    raw_indexed, y_w = warmup_target(raw_df)

    pred_frames: list[pd.DataFrame] = []
    future_preds: dict[str, dict[int, dict[str, float]]] = {name: {} for name in scenarios}
    max_h = max(horizons)

    for model_name, cols in scenarios.items():
        best_params = h1_tuning_summary[model_name]["h1"]["best_params"]
        mdl_train = _make_regressor(best_params, random_state=random_state)
        mdl_train.fit(train_h1[cols], train_h1["target_delta_h"])

        for h in horizons:
            h_df = build_horizon_dataset(mart_df, h)
            test_df = h_df[h_df["split"] == "test"].reset_index(drop=True)
            y_hats = []
            for origin_mk in test_df["origin_month_key"].astype("int64"):
                y_hist_init = y_w.loc[: int(origin_mk)].to_numpy(dtype=float).tolist()
                origin_exog = _extract_origin_exog(raw_indexed, int(origin_mk))
                step_preds = _roll_xgb_recursive(mdl_train, cols, y_hist_init, int(origin_mk), origin_exog, steps=h)
                y_hats.append(step_preds[-1])

            pred_frames.append(_format_mh_predictions(
                horizon=h,
                origin_month_key=test_df["origin_month_key"],
                month_key=test_df["month_key"],
                model_name=model_name,
                actual_usd_t=test_df["y"],
                predicted_usd_t=y_hats,
            ))

        mdl_full = _make_regressor(best_params, random_state=random_state)
        mdl_full.fit(h1_df[cols], h1_df["target_delta_h"])
        fut_hist_init = y_w.loc[:FUTURE_ORIGIN].to_numpy(dtype=float).tolist()
        fut_exog = _extract_origin_exog(raw_indexed, FUTURE_ORIGIN)
        fut_roll = _roll_xgb_recursive(mdl_full, cols, fut_hist_init, FUTURE_ORIGIN, fut_exog, steps=max_h)
        for h in horizons:
            future_preds[model_name][h] = {
                "predicted_usd_t": fut_roll[h - 1],
                "lower_95": np.nan,
                "upper_95": np.nan,
                "pi_method": "empirical_backtest_rmse_95",
            }

    return pred_frames, future_preds


def _run_sarimax_exog_recursive_multi_horizon(
    mart_df: pd.DataFrame,
    raw_df: pd.DataFrame,
    horizons: tuple[int, ...],
) -> tuple[list[pd.DataFrame], dict[int, dict[str, float]], dict]:
    """Fit 1 mô hình SARIMAX-Exog 1-step duy nhất, giữ nguyên exog tại origin và dự báo đệ quy h bước."""
    exog_cols = list(SARIMAX_EXOG_FEATURES)
    h1_df = build_horizon_dataset(mart_df, 1)
    train_mask = (h1_df["split"] == "train").to_numpy()
    train_df = h1_df[train_mask].reset_index(drop=True)
    raw_sorted = raw_df.sort_values("month_key").set_index("month_key")
    mk_to_pos = {int(mk): pos for pos, mk in enumerate(h1_df["month_key"].astype("int64"))}

    imp = SimpleImputer(strategy="median").fit(train_df[exog_cols])
    sc = StandardScaler().fit(imp.transform(train_df[exog_cols]))
    ex_all = sc.transform(imp.transform(h1_df[exog_cols]))
    ex_train = ex_all[train_mask]
    y_all_log = np.log(h1_df["y"].to_numpy(dtype=float))
    y_train_log = y_all_log[train_mask]

    best_res, best_order = _select_sarimax_exog_fit(y_train_log, ex_train)
    frozen_params = np.asarray(best_res.params, dtype=float).copy()

    pred_frames: list[pd.DataFrame] = []
    max_drift = 0.0
    for h in horizons:
        h_df = build_horizon_dataset(mart_df, h)
        test_df = h_df[h_df["split"] == "test"].reset_index(drop=True)
        preds, lows, highs = [], [], []
        for origin_mk in test_df["origin_month_key"].astype("int64"):
            origin_pos = mk_to_pos[int(origin_mk)]
            raw_o = raw_sorted.loc[int(origin_mk)]
            ex_o_df = pd.DataFrame([{
                "thai5_lag_1": float(raw_o["usda_thai5_usd_t"]),
                "pak5_lag_1": raw_o["usda_pak5_usd_t"],
                "india_parb_lag_1": raw_o["usda_india_parb5_usd_t"],
            }], columns=exog_cols)
            ex_o = sc.transform(imp.transform(ex_o_df))
            ex_future = np.repeat(ex_o, h, axis=0)
            p, lo, hi, drift = _sarimax_frozen_forecast(
                y_prefix=y_all_log[: origin_pos + 1],
                order=best_order,
                seasonal_order=(0, 0, 0, 0),
                frozen_params=frozen_params,
                steps=h,
                exog_prefix=ex_all[: origin_pos + 1],
                exog_future=ex_future,
            )
            max_drift = max(max_drift, drift)
            preds.append(p)
            lows.append(lo)
            highs.append(hi)

        pred_frames.append(_format_mh_predictions(
            horizon=h,
            origin_month_key=test_df["origin_month_key"],
            month_key=test_df["month_key"],
            model_name="sarimax_exog",
            actual_usd_t=test_df["y"],
            predicted_usd_t=preds,
            lower_95=lows,
            upper_95=highs,
        ))

    # Full fit 2010..2025 để dự báo đệ quy 2026-01..2026-06 từ origin 2025-12
    imp_full = SimpleImputer(strategy="median").fit(h1_df[exog_cols])
    sc_full = StandardScaler().fit(imp_full.transform(h1_df[exog_cols]))
    ex_full = sc_full.transform(imp_full.transform(h1_df[exog_cols]))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        full_res = SARIMAX(
            y_all_log,
            exog=ex_full,
            order=best_order,
            enforce_stationarity=False,
            enforce_invertibility=False,
        ).fit(disp=False, maxiter=200)

    raw_fut = raw_sorted.loc[FUTURE_ORIGIN]
    ex_fut_df = pd.DataFrame([{
        "thai5_lag_1": float(raw_fut["usda_thai5_usd_t"]),
        "pak5_lag_1": raw_fut["usda_pak5_usd_t"],
        "india_parb_lag_1": raw_fut["usda_india_parb5_usd_t"],
    }], columns=exog_cols)
    max_h = max(horizons)
    ex_future_2026 = np.repeat(sc_full.transform(imp_full.transform(ex_fut_df)), max_h, axis=0)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fc26 = full_res.get_forecast(steps=max_h, exog=ex_future_2026)
        m26 = np.asarray(fc26.predicted_mean, dtype=float)
        ci26 = np.asarray(fc26.conf_int(alpha=0.05), dtype=float)

    future_preds = {
        h: {
            "predicted_usd_t": float(np.exp(m26[h - 1])),
            "lower_95": float(np.exp(ci26[h - 1, 0])),
            "upper_95": float(np.exp(ci26[h - 1, 1])),
            "pi_method": "analytical_95",
        }
        for h in horizons
    }
    meta = {
        "best_order": list(best_order),
        "max_param_drift": max_drift,
        "exog_strategy": "origin_carry_forward",
    }
    return pred_frames, future_preds, meta


def compare_direct_vs_recursive(
    direct_metrics_df: pd.DataFrame,
    recursive_metrics_df: pd.DataFrame,
) -> pd.DataFrame:
    """So sánh định lượng giữa dự báo trực tiếp (Direct) và đệ quy (Recursive)."""
    merged = direct_metrics_df.merge(
        recursive_metrics_df,
        on=["horizon", "model_name", "eval_period", "n_months"],
        suffixes=("_direct", "_recursive"),
    )
    delta_mae = merged["mae_recursive"] - merged["mae_direct"]
    pct_diff = np.where(merged["mae_direct"] > 0, delta_mae / merged["mae_direct"] * 100.0, 0.0)
    winners = np.where(
        np.abs(delta_mae) <= 1e-4,
        "tie",
        np.where(merged["mae_direct"] < merged["mae_recursive"], "direct", "recursive"),
    )
    out = pd.DataFrame({
        "horizon": merged["horizon"].astype("int64"),
        "model_name": merged["model_name"],
        "eval_period": merged["eval_period"],
        "n_months": merged["n_months"].astype("int64"),
        "direct_mae": merged["mae_direct"].round(4),
        "recursive_mae": merged["mae_recursive"].round(4),
        "delta_mae_rec_minus_dir": delta_mae.round(4),
        "pct_diff_mae": np.round(pct_diff, 2),
        "direct_rmse": merged["rmse_direct"].round(4),
        "recursive_rmse": merged["rmse_recursive"].round(4),
        "direct_mape": merged["mape_direct"].round(4),
        "recursive_mape": merged["mape_recursive"].round(4),
        "direct_mase": merged["mase_vs_naive_h_direct"].round(4),
        "recursive_mase": merged["mase_vs_naive_h_recursive"].round(4),
        "winner": winners,
    })
    rank = {name: i for i, name in enumerate(ALL_MODELS)}
    out["_rank"] = out["model_name"].map(rank).fillna(99)
    return out.sort_values(["eval_period", "horizon", "_rank"]).drop(columns="_rank").reset_index(drop=True)


def evaluate_multi_horizon(pred_df: pd.DataFrame) -> pd.DataFrame:
    """Tính MAE, RMSE, MAPE, sMAPE, MASE theo (model_name, horizon, eval_period)."""
    rows = []
    horizons = sorted(pred_df["horizon"].unique().tolist())
    for h in horizons:
        h_sub = pred_df[pred_df["horizon"] == h]
        naive_sub = h_sub[h_sub["model_name"] == "naive"]
        for model_name in ALL_MODELS:
            sub = h_sub[h_sub["model_name"] == model_name]
            if sub.empty:
                continue
            for label, start_mk, end_mk in EVAL_PERIODS:
                win = sub[sub["month_key"].between(start_mk, end_mk)]
                scores = compute_error_metrics(win["actual_usd_t"], win["predicted_usd_t"])
                naive_win = naive_sub[naive_sub["month_key"].between(start_mk, end_mk)]
                naive_mae_h = float(np.mean(np.abs(naive_win["error_usd_t"]))) if not naive_win.empty else np.nan
                mase_h = float(scores["mae"] / naive_mae_h) if naive_mae_h and naive_mae_h > 0 else np.nan
                rows.append({
                    "horizon": int(h),
                    "model_name": model_name,
                    "eval_period": label,
                    "n_months": len(win),
                    "mae": round(scores["mae"], 4),
                    "rmse": round(scores["rmse"], 4),
                    "mape": round(scores["mape"], 4),
                    "smape": round(scores["smape"], 4),
                    "mase_vs_naive_h": round(mase_h, 4),
                })
    return pd.DataFrame(rows)


def audit_multi_horizon_dq19(
    raw_df: pd.DataFrame,
    mart_df: pd.DataFrame,
    mh_pred_df: pd.DataFrame,
    tuning_summary: dict,
    horizons: tuple[int, ...] = KEY_HORIZONS,
    recursive_pred_df: pd.DataFrame | None = None,
    recursive_sarimax_meta: dict | None = None,
) -> dict:
    """Kiểm định chống rò rỉ DQ19 cho cả dự báo Direct và Recursive (alignment, gap CV, counterfactual 202307)."""
    for h in sorted(mh_pred_df["horizon"].unique()):
        sub = mh_pred_df[mh_pred_df["horizon"] == int(h)]
        expected_origins = [shift_month_key(int(mk), -int(h)) for mk in sub["month_key"]]
        if sub["origin_month_key"].astype("int64").tolist() != expected_origins:
            raise AssertionError(f"origin_month_key mismatch at horizon h={h}")

    assert tuning_summary["sarima"]["max_param_drift"] == 0.0, "SARIMA param drift detected"
    for h_key, info in tuning_summary["sarimax_exog"].items():
        assert info["max_param_drift"] == 0.0, f"SARIMAX-Exog param drift detected at {h_key}"

    perturb_mk = 202307
    perturb_val = 9999.0
    corr_raw = raw_df.copy().sort_values("month_key").reset_index(drop=True)
    corr_raw.loc[corr_raw["month_key"] >= perturb_mk, "wb_vn5_usd_t"] = perturb_val
    for col in ("usda_thai5_usd_t", "usda_india_parb5_usd_t", "usda_pak5_usd_t", "wb_urea_usd_t", "wb_crude_oil_usd_bbl"):
        corr_raw.loc[corr_raw["month_key"] >= perturb_mk, col] = perturb_val
    corr_mart = build_mart(corr_raw)

    audit_horizons = [int(h) for h in horizons if int(h) in mh_pred_df["horizon"].unique()]
    counterfactual_results = {}
    gap_cv_checks = {}

    for h in audit_horizons:
        h_orig = build_horizon_dataset(mart_df, h)
        h_corr = build_horizon_dataset(corr_mart, h)
        tr_orig = h_orig[h_orig["split"] == "train"].reset_index(drop=True)
        te_orig = h_orig[h_orig["split"] == "test"].reset_index(drop=True)
        te_corr = h_corr[h_corr["split"] == "test"].reset_index(drop=True)

        gap = max(0, h - 1)
        fold_ok = True
        for tr_idx, va_idx in TimeSeriesSplit(n_splits=5, gap=gap).split(tr_orig):
            tr_target_max = int(tr_orig.loc[tr_idx[-1], "month_key"])
            va_origin_min = int(tr_orig.loc[va_idx[0], "origin_month_key"])
            va_target_max = int(tr_orig.loc[va_idx[-1], "month_key"])
            if not (tr_target_max <= va_origin_min and va_target_max <= TRAIN_END):
                fold_ok = False
        assert fold_ok, f"TimeSeriesSplit gap={gap} overlap at h={h}"
        gap_cv_checks[f"h{h}"] = {"gap": gap, "train_rows": len(tr_orig), "leakage_free": True}

        # Counterfactual XGBoost Competitor
        xgb_params = tuning_summary["xgb_competitor"][f"h{h}"]["best_params"]
        xgb_mdl = _make_regressor(xgb_params, random_state=RANDOM_STATE)
        xgb_mdl.fit(tr_orig[COMPETITOR_FEATURES], tr_orig["target_delta_h"])
        p_orig = te_orig["y_anchor"].to_numpy(dtype=float) + xgb_mdl.predict(te_orig[COMPETITOR_FEATURES])
        p_corr = te_corr["y_anchor"].to_numpy(dtype=float) + xgb_mdl.predict(te_corr[COMPETITOR_FEATURES])

        before_mask = te_orig["origin_month_key"].to_numpy(dtype="int64") < perturb_mk
        after_mask = ~before_mask
        xgb_before = float(np.max(np.abs(p_orig[before_mask] - p_corr[before_mask])))
        xgb_after = float(np.max(np.abs(p_orig[after_mask] - p_corr[after_mask])))
        assert xgb_before == 0.0 and xgb_after > 0.0, f"XGB counterfactual failed h={h}: {xgb_before}, {xgb_after}"

        # Counterfactual SARIMAX-Exog
        exog_cols = list(SARIMAX_EXOG_FEATURES)
        ex_frames_orig, _, _, _ = _run_sarimax_exog_multi_horizon(mart_df, raw_df, horizons=(h,))
        ex_frames_corr, _, _, _ = _run_sarimax_exog_multi_horizon(corr_mart, corr_raw, horizons=(h,))
        s_orig = ex_frames_orig[0].sort_values("month_key")["predicted_usd_t"].to_numpy(dtype=float)
        s_corr = ex_frames_corr[0].sort_values("month_key")["predicted_usd_t"].to_numpy(dtype=float)
        sx_before = float(np.max(np.abs(s_orig[before_mask] - s_corr[before_mask])))
        sx_after = float(np.max(np.abs(s_orig[after_mask] - s_corr[after_mask])))
        assert sx_before == 0.0 and sx_after > 0.0, f"SARIMAX-Exog counterfactual failed h={h}: {sx_before}, {sx_after}"

        counterfactual_results[f"h{h}"] = {
            "perturb_origin_cutoff": perturb_mk,
            "n_pre_perturb_test_rows": int(before_mask.sum()),
            "n_post_perturb_test_rows": int(after_mask.sum()),
            "xgb_competitor_diff_before": xgb_before,
            "xgb_competitor_diff_after": round(xgb_after, 4),
            "sarimax_exog_diff_before": sx_before,
            "sarimax_exog_diff_after": round(sx_after, 4),
        }

    rec_checks: dict | None = None
    if recursive_pred_df is not None:
        h1_max_diff: float | None = None
        if 1 in mh_pred_df["horizon"].unique() and 1 in recursive_pred_df["horizon"].unique():
            h1_dir = mh_pred_df[mh_pred_df["horizon"] == 1].sort_values(["model_name", "month_key"]).reset_index(drop=True)
            h1_rec = recursive_pred_df[recursive_pred_df["horizon"] == 1].sort_values(["model_name", "month_key"]).reset_index(drop=True)
            h1_max_diff = float(np.max(np.abs(h1_dir["predicted_usd_t"].to_numpy(dtype=float) - h1_rec["predicted_usd_t"].to_numpy(dtype=float))))
            assert h1_max_diff <= 1e-5, f"h=1 direct vs recursive mismatch: {h1_max_diff}"

        if recursive_sarimax_meta is not None:
            assert recursive_sarimax_meta["max_param_drift"] == 0.0, "Recursive SARIMAX-Exog param drift detected"

        rec_cf: dict[str, dict] = {}
        for h in audit_horizons:
            h_orig = build_horizon_dataset(mart_df, h)
            te_orig = h_orig[h_orig["split"] == "test"].reset_index(drop=True)
            before_mask = te_orig["origin_month_key"].to_numpy(dtype="int64") < perturb_mk
            after_mask = ~before_mask

            xgb_r_orig, _ = _run_xgb_recursive_multi_horizon(mart_df, raw_df, (h,), tuning_summary)
            xgb_r_corr, _ = _run_xgb_recursive_multi_horizon(corr_mart, corr_raw, (h,), tuning_summary)
            xr_o = [f for f in xgb_r_orig if f["model_name"].iloc[0] == "xgb_competitor"][0].sort_values("month_key")["predicted_usd_t"].to_numpy(dtype=float)
            xr_c = [f for f in xgb_r_corr if f["model_name"].iloc[0] == "xgb_competitor"][0].sort_values("month_key")["predicted_usd_t"].to_numpy(dtype=float)
            xr_before = float(np.max(np.abs(xr_o[before_mask] - xr_c[before_mask])))
            xr_after = float(np.max(np.abs(xr_o[after_mask] - xr_c[after_mask])))
            assert xr_before == 0.0 and xr_after > 0.0, f"Recursive XGB counterfactual failed h={h}: {xr_before}, {xr_after}"

            sx_r_orig, _, _ = _run_sarimax_exog_recursive_multi_horizon(mart_df, raw_df, (h,))
            sx_r_corr, _, _ = _run_sarimax_exog_recursive_multi_horizon(corr_mart, corr_raw, (h,))
            sr_o = sx_r_orig[0].sort_values("month_key")["predicted_usd_t"].to_numpy(dtype=float)
            sr_c = sx_r_corr[0].sort_values("month_key")["predicted_usd_t"].to_numpy(dtype=float)
            sr_before = float(np.max(np.abs(sr_o[before_mask] - sr_c[before_mask])))
            sr_after = float(np.max(np.abs(sr_o[after_mask] - sr_c[after_mask])))
            assert sr_before == 0.0 and sr_after > 0.0, f"Recursive SARIMAX counterfactual failed h={h}: {sr_before}, {sr_after}"

            rec_cf[f"h{h}"] = {
                "xgb_competitor_diff_before": xr_before,
                "xgb_competitor_diff_after": round(xr_after, 4),
                "sarimax_exog_diff_before": sr_before,
                "sarimax_exog_diff_after": round(sr_after, 4),
            }

        rec_checks = {
            "h1_direct_vs_recursive_max_diff": h1_max_diff,
            "sarimax_exog_max_param_drift": recursive_sarimax_meta["max_param_drift"] if recursive_sarimax_meta else 0.0,
            "counterfactual_checks": rec_cf,
        }

    report = {
        "overall_status": "PASS",
        "audited_horizons": audit_horizons,
        "sarima_max_param_drift": tuning_summary["sarima"]["max_param_drift"],
        "gap_cv_checks": gap_cv_checks,
        "counterfactual_checks": counterfactual_results,
    }
    if rec_checks is not None:
        report["recursive_checks"] = rec_checks
    return report


def _plot_multi_horizon_charts(
    mart_df: pd.DataFrame,
    mh_pred_df: pd.DataFrame,
    mh_metrics_df: pd.DataFrame,
    future_df: pd.DataFrame,
    out_dir: Path,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)

    # 1. Error vs horizon curves (2023-2025)
    m_all = mh_metrics_df[mh_metrics_df["eval_period"] == "2023-2025"].copy()
    fig, axes = plt.subplots(1, 3, figsize=(15, 4.8), dpi=180)
    for ax, col, ylabel in zip(axes, ["mae", "rmse", "mape"], ["MAE (USD/tấn)", "RMSE (USD/tấn)", "MAPE (%)"]):
        for model_name in ALL_MODELS:
            sub = m_all[m_all["model_name"] == model_name].sort_values("horizon")
            style = MODEL_STYLES[model_name]
            ax.plot(sub["horizon"], sub[col], marker="o", lw=2.0, label=style["label"], color=style["color"], ls=style["ls"])
        ax.set_title(ylabel, fontsize=10.5, fontweight="bold")
        ax.set_xlabel("Chân trời dự báo h (tháng)")
        ax.set_xticks(sorted(m_all["horizon"].unique()))
        ax.grid(ls="--", alpha=0.35)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.suptitle("Sai số dự báo theo chân trời h = 1..6 tháng (Tập test 2023–2025)", fontsize=12.5, fontweight="bold", y=0.99)
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 0.92), ncol=5, frameon=False, fontsize=8.5)
    fig.tight_layout(rect=[0, 0, 1, 0.85])
    fig.savefig(out_dir / "fig_mh1_error_by_horizon.png", dpi=180, bbox_inches="tight")
    plt.close(fig)

    # 2. Actual vs Predicted at h = 3 and h = 6
    panel_hs = [h for h in (3, 6) if h in mh_pred_df["horizon"].unique()]
    if panel_hs:
        fig, axes = plt.subplots(1, len(panel_hs), figsize=(14, 5.0), sharey=True, dpi=180, squeeze=False)
        axes = axes[0]
        for ax, h in zip(axes, panel_hs):
            sub_h = mh_pred_df[mh_pred_df["horizon"] == h].copy()
            sub_h["month_date"] = pd.to_datetime(sub_h["month_key"].astype(str), format="%Y%m")
            act = sub_h[["month_date", "actual_usd_t"]].drop_duplicates().sort_values("month_date")
            ax.plot(act["month_date"], act["actual_usd_t"], color="#111827", lw=2.3, marker="o", ms=3.0, label="Actual (WB VN 5%)")
            for model_name in ALL_MODELS:
                s = sub_h[sub_h["model_name"] == model_name].sort_values("month_date")
                style = MODEL_STYLES[model_name]
                ax.plot(s["month_date"], s["predicted_usd_t"], lw=1.8, label=style["label"], color=style["color"], ls=style["ls"])
            ax.axvspan(SHOCK_SPAN[0], SHOCK_SPAN[1], color="#ef4444", alpha=0.12, label="Ấn Độ cấm XK (07/2023-08/2024)")
            ax.set_title(f"Chân trời h = {h} tháng (2023–2025)", fontsize=10.5, fontweight="bold")
            ax.xaxis.set_major_locator(mdates.MonthLocator(interval=4))
            ax.xaxis.set_major_formatter(mdates.DateFormatter("%m/%Y"))
            ax.tick_params(axis="x", rotation=25)
            ax.grid(axis="y", ls="--", alpha=0.35)
        axes[0].set_ylabel("Giá FOB (USD/tấn)")
        handles, labels = axes[0].get_legend_handles_labels()
        fig.suptitle("Đối chiếu giá thực tế và dự báo trung hạn (h = 3 tháng & h = 6 tháng)", fontsize=12.5, fontweight="bold", y=0.99)
        fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 0.92), ncol=4, frameon=False, fontsize=8.5)
        fig.tight_layout(rect=[0, 0, 1, 0.83])
        fig.savefig(out_dir / "fig_mh2_actual_vs_pred_h3_h6.png", dpi=180, bbox_inches="tight")
        plt.close(fig)

    # 3. Future 2026-01..2026-06 forecast from 2025-12
    hist = mart_df[mart_df["month_key"] >= 202501].copy()
    hist["month_date"] = pd.to_datetime(hist["month_key"].astype(str), format="%Y%m")
    fut = future_df.copy()
    fut["month_date"] = pd.to_datetime(fut["month_start"])

    fig, ax = plt.subplots(figsize=(12, 5.0), dpi=180)
    ax.plot(hist["month_date"], hist["y"], color="#111827", lw=2.4, marker="o", ms=4.0, label="Actual 2025 (WB VN 5%)")
    last_dt = hist["month_date"].iloc[-1]
    last_y = float(hist["y"].iloc[-1])

    sx_fut = fut[fut["model_name"] == "sarimax_exog"].sort_values("month_date")
    if not sx_fut.empty:
        ax.fill_between(sx_fut["month_date"], sx_fut["lower_95"], sx_fut["upper_95"], color="#7c3aed", alpha=0.14, label="SARIMAX-Exog CI 95%")

    for model_name in ALL_MODELS:
        s = fut[fut["model_name"] == model_name].sort_values("month_date")
        style = MODEL_STYLES[model_name]
        xs = pd.concat([pd.Series([last_dt]), s["month_date"]], ignore_index=True)
        ys = np.concatenate([[last_y], s["predicted_usd_t"].to_numpy(dtype=float)])
        ax.plot(xs, ys, lw=2.0, marker="s", ms=4.0, label=style["label"], color=style["color"], ls=style["ls"])

    ax.axvline(last_dt, color="#475569", ls=":", lw=1.4)
    ax.set_title("Dự báo giá gạo Việt Nam 5% tấm giai đoạn 2026-01 đến 2026-06 (Origin: 2025-12)", fontsize=11.5, fontweight="bold", pad=45)
    ax.set_ylabel("Giá FOB (USD/tấn)")
    ax.xaxis.set_major_locator(mdates.MonthLocator(interval=1))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%m/%Y"))
    ax.tick_params(axis="x", rotation=25)
    ax.grid(axis="y", ls="--", alpha=0.35)
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=4, frameon=False, fontsize=8.5)
    fig.tight_layout()
    fig.savefig(out_dir / "fig_mh3_future_forecast_2026_h1_h6.png", dpi=180, bbox_inches="tight")
    plt.close(fig)


def _plot_direct_vs_recursive_charts(
    mart_df: pd.DataFrame,
    direct_pred_df: pd.DataFrame,
    recursive_pred_df: pd.DataFrame,
    comparison_df: pd.DataFrame,
    direct_future_df: pd.DataFrame,
    recursive_future_df: pd.DataFrame,
    out_dir: Path,
) -> None:
    """Vẽ 2 biểu đồ so sánh chiến lược Direct vs Recursive (h = 1..6 & tương lai 2026)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    comp_2325 = comparison_df[comparison_df["eval_period"] == "2023-2025"].copy()

    # Chart 4: 3-panel MAE comparison across h=1..6 for xgb_base, xgb_competitor, sarimax_exog
    focus_models = ["xgb_base", "xgb_competitor", "sarimax_exog"]
    titles = {
        "xgb_base": "XGBoost Base (14 biến)",
        "xgb_competitor": "XGBoost Competitor (20 biến)",
        "sarimax_exog": "SARIMAX-Exog (3 biến đối thủ)",
    }
    fig, axes = plt.subplots(1, 3, figsize=(15, 4.9), sharey=True, dpi=180)
    for ax, m_name in zip(axes, focus_models):
        sub = comp_2325[comp_2325["model_name"] == m_name].sort_values("horizon")
        hs = sub["horizon"].to_numpy()
        d_mae = sub["direct_mae"].to_numpy()
        r_mae = sub["recursive_mae"].to_numpy()
        ax.plot(hs, d_mae, marker="o", lw=2.3, color="#0f766e", label="Direct (Chuyên biệt từng h)")
        ax.plot(hs, r_mae, marker="s", lw=2.2, ls="--", color="#b45309", label="Recursive (Học từ giá dự báo)")
        for h_mark in (3, 6):
            row_h = sub[sub["horizon"] == h_mark]
            if not row_h.empty:
                dv = float(row_h["direct_mae"].iloc[0])
                rv = float(row_h["recursive_mae"].iloc[0])
                diff = rv - dv
                ax.annotate(
                    f"h={h_mark}\nD:{dv:.1f} | R:{rv:.1f}\n({diff:+.1f})",
                    xy=(h_mark, max(dv, rv)),
                    xytext=(h_mark - 0.55 if h_mark == 6 else h_mark - 0.1, max(dv, rv) + 6.5),
                    fontsize=7.8,
                    fontweight="bold",
                    color="#0f172a",
                    bbox={"boxstyle": "round,pad=0.22", "fc": "#ffffff", "ec": "#cbd5e1", "alpha": 0.94},
                )
        ax.set_title(titles[m_name], fontsize=10.5, fontweight="bold")
        ax.set_xlabel("Chân trời h (tháng)")
        ax.set_xticks(hs)
        ax.grid(ls="--", alpha=0.35)
    axes[0].set_ylabel("Test MAE 2023–2025 (USD/tấn)")
    axes[0].set_ylim(0, max(comp_2325["direct_mae"].max(), comp_2325["recursive_mae"].max()) + 22)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.suptitle("So sánh 2 cách dự báo đa chân trời (h = 1..6): Direct vs Recursive (2023–2025)", fontsize=12.5, fontweight="bold", y=0.99)
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 0.92), ncol=2, frameon=False, fontsize=9.2)
    fig.tight_layout(rect=[0, 0, 1, 0.85])
    fig.savefig(out_dir / "fig_mh4_direct_vs_recursive_error.png", dpi=180, bbox_inches="tight")
    plt.close(fig)

    # Chart 5: Left = h=6 backtest (2023-2025); Right = Future 2026-01..2026-06
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14.4, 5.0), dpi=180, gridspec_kw={"width_ratios": [1.35, 1.0]})

    h6_d = direct_pred_df[direct_pred_df["horizon"] == 6].copy()
    h6_r = recursive_pred_df[recursive_pred_df["horizon"] == 6].copy()
    h6_d["month_date"] = pd.to_datetime(h6_d["month_key"].astype(str), format="%Y%m")
    h6_r["month_date"] = pd.to_datetime(h6_r["month_key"].astype(str), format="%Y%m")
    act = h6_d[["month_date", "actual_usd_t"]].drop_duplicates().sort_values("month_date")

    ax1.plot(act["month_date"], act["actual_usd_t"], color="#111827", lw=2.3, marker="o", ms=3.0, label="Actual (WB VN 5%)")
    pair_styles = [
        ("xgb_competitor", "#0f766e", "XGB Competitor"),
        ("sarimax_exog", "#1d4ed8", "SARIMAX-Exog"),
    ]
    for m_name, color, lbl in pair_styles:
        sd = h6_d[h6_d["model_name"] == m_name].sort_values("month_date")
        sr = h6_r[h6_r["model_name"] == m_name].sort_values("month_date")
        ax1.plot(sd["month_date"], sd["predicted_usd_t"], color=color, lw=1.9, ls="-", label=f"{lbl} — Direct")
        ax1.plot(sr["month_date"], sr["predicted_usd_t"], color=color, lw=1.9, ls="--", label=f"{lbl} — Recursive")

    ax1.axvspan(SHOCK_SPAN[0], SHOCK_SPAN[1], color="#ef4444", alpha=0.10, label="Ấn Độ cấm XK")
    ax1.set_title("(A) Đối chiếu tại h = 6 tháng (2023–2025)", fontsize=10.5, fontweight="bold")
    ax1.set_ylabel("Giá FOB (USD/tấn)")
    ax1.xaxis.set_major_locator(mdates.MonthLocator(interval=4))
    ax1.xaxis.set_major_formatter(mdates.DateFormatter("%m/%Y"))
    ax1.tick_params(axis="x", rotation=25)
    ax1.grid(axis="y", ls="--", alpha=0.35)
    ax1.legend(loc="upper right", fontsize=7.6, frameon=True, framealpha=0.92)

    # Right panel: 2026-01..2026-06
    hist = mart_df[mart_df["month_key"] >= 202506].copy()
    hist["month_date"] = pd.to_datetime(hist["month_key"].astype(str), format="%Y%m")
    last_dt = hist["month_date"].iloc[-1]
    last_y = float(hist["y"].iloc[-1])

    fut_d = direct_future_df.copy()
    fut_r = recursive_future_df.copy()
    fut_d["month_date"] = pd.to_datetime(fut_d["month_start"])
    fut_r["month_date"] = pd.to_datetime(fut_r["month_start"])

    ax2.plot(hist["month_date"], hist["y"], color="#111827", lw=2.3, marker="o", ms=3.5, label="Actual H2/2025")
    for m_name, color, lbl in pair_styles:
        sd = fut_d[fut_d["model_name"] == m_name].sort_values("month_date")
        sr = fut_r[fut_r["model_name"] == m_name].sort_values("month_date")
        ax2.plot(
            pd.concat([pd.Series([last_dt]), sd["month_date"]], ignore_index=True),
            np.concatenate([[last_y], sd["predicted_usd_t"].to_numpy(dtype=float)]),
            color=color, lw=2.0, ls="-", marker="o", ms=4.0, label=f"{lbl} — Direct",
        )
        ax2.plot(
            pd.concat([pd.Series([last_dt]), sr["month_date"]], ignore_index=True),
            np.concatenate([[last_y], sr["predicted_usd_t"].to_numpy(dtype=float)]),
            color=color, lw=2.0, ls="--", marker="s", ms=4.0, label=f"{lbl} — Recursive",
        )
    ax2.axvline(last_dt, color="#475569", ls=":", lw=1.4)
    ax2.set_title("(B) Dự báo Tương lai 2026-01..2026-06 (Origin 2025-12)", fontsize=10.5, fontweight="bold")
    ax2.xaxis.set_major_locator(mdates.MonthLocator(interval=2))
    ax2.xaxis.set_major_formatter(mdates.DateFormatter("%m/%Y"))
    ax2.tick_params(axis="x", rotation=25)
    ax2.grid(axis="y", ls="--", alpha=0.35)
    ax2.legend(loc="upper right", fontsize=7.6, frameon=True, framealpha=0.92)

    fig.suptitle("Quỹ đạo Dự báo Direct vs Recursive ở h = 6 và Triển vọng 6 Tháng 2026", fontsize=12.5, fontweight="bold", y=0.99)
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(out_dir / "fig_mh5_direct_vs_recursive_h6_and_2026.png", dpi=180, bbox_inches="tight")
    plt.close(fig)


def run_multi_horizon_pipeline(
    mart_df: pd.DataFrame,
    raw_df: pd.DataFrame,
    horizons: tuple[int, ...] = DEFAULT_HORIZONS,
    n_splits: int = 5,
    n_perm_repeats: int = 30,
    param_grid: dict | None = None,
    output_dir: str | Path | None = None,
) -> dict:
    """Chạy cả Direct và Recursive (h = 1..6) cho 5 mô hình, so sánh, dự báo 2026 và audit DQ19."""
    hs = tuple(sorted(set(int(h) for h in horizons)))
    naive_frames, naive_fut = _run_naive_multi_horizon(mart_df, raw_df, hs)
    sarima_frames, sarima_fut, sarima_meta = _run_sarima_multi_horizon(mart_df, hs, use_log=True)
    xgb_frames, xgb_fut, xgb_fi, xgb_tuning = _run_xgb_multi_horizon(
        mart_df, raw_df, hs, param_grid=param_grid, n_splits=n_splits, n_perm_repeats=n_perm_repeats,
    )
    sx_frames, sx_fut, sx_fi, sx_tuning = _run_sarimax_exog_multi_horizon(mart_df, raw_df, hs)

    rank = {name: i for i, name in enumerate(ALL_MODELS)}
    pred_df = pd.concat([*naive_frames, *sarima_frames, *xgb_frames, *sx_frames], ignore_index=True)
    pred_df["_rank"] = pred_df["model_name"].map(rank).fillna(99)
    pred_df = pred_df.sort_values(["horizon", "_rank", "month_key"]).drop(columns="_rank").reset_index(drop=True)
    metrics_df = evaluate_multi_horizon(pred_df)

    # Recursive (Iterative) strategy using 1-step models when horizon=1 is present or tuned on h=1
    h1_xgb_tuning = xgb_tuning
    if 1 not in hs:
        _, _, _, h1_xgb_tuning = _run_xgb_multi_horizon(
            mart_df, raw_df, (1,), param_grid=param_grid, n_splits=n_splits, n_perm_repeats=0,
        )
    xgb_rec_frames, xgb_rec_fut = _run_xgb_recursive_multi_horizon(mart_df, raw_df, hs, h1_tuning_summary=h1_xgb_tuning)
    sx_rec_frames, sx_rec_fut, sx_rec_meta = _run_sarimax_exog_recursive_multi_horizon(mart_df, raw_df, hs)

    rec_pred_df = pd.concat([*naive_frames, *sarima_frames, *xgb_rec_frames, *sx_rec_frames], ignore_index=True)
    rec_pred_df["_rank"] = rec_pred_df["model_name"].map(rank).fillna(99)
    rec_pred_df = rec_pred_df.sort_values(["horizon", "_rank", "month_key"]).drop(columns="_rank").reset_index(drop=True)
    rec_metrics_df = evaluate_multi_horizon(rec_pred_df)
    comparison_df = compare_direct_vs_recursive(metrics_df, rec_metrics_df)

    def _build_future_df(fut_map: dict[str, dict[int, dict[str, float]]], m_df: pd.DataFrame) -> pd.DataFrame:
        rmse_lookup = {
            (r["model_name"], int(r["horizon"])): float(r["rmse"])
            for _, r in m_df[m_df["eval_period"] == "2023-2025"].iterrows()
        }
        rows = []
        for h in hs:
            target_mk = shift_month_key(FUTURE_ORIGIN, h)
            target_dt = pd.Timestamp(f"{target_mk}01").strftime("%Y-%m-%d")
            for model_name in ALL_MODELS:
                entry = fut_map[model_name][h]
                pred_val = float(entry["predicted_usd_t"])
                if entry["pi_method"] == "analytical_95":
                    lo = float(entry["lower_95"])
                    hi = float(entry["upper_95"])
                else:
                    rmse_h = rmse_lookup[(model_name, h)]
                    lo = max(1.0, pred_val - 1.96 * rmse_h)
                    hi = pred_val + 1.96 * rmse_h
                rows.append({
                    "horizon": int(h),
                    "origin_month_key": FUTURE_ORIGIN,
                    "month_key": int(target_mk),
                    "month_start": target_dt,
                    "model_name": model_name,
                    "predicted_usd_t": round(pred_val, 4),
                    "lower_95": round(lo, 4),
                    "upper_95": round(hi, 4),
                    "pi_method": entry["pi_method"],
                })
        return pd.DataFrame(rows, columns=FUTURE_COLUMNS)

    all_fut = {"naive": naive_fut, "sarima": sarima_fut, **xgb_fut, "sarimax_exog": sx_fut}
    all_rec_fut = {"naive": naive_fut, "sarima": sarima_fut, **xgb_rec_fut, "sarimax_exog": sx_rec_fut}
    future_df = _build_future_df(all_fut, metrics_df)
    rec_future_df = _build_future_df(all_rec_fut, rec_metrics_df)

    fi_df = pd.concat([*xgb_fi, *sx_fi], ignore_index=True) if (xgb_fi or sx_fi) else pd.DataFrame()
    tuning_summary = {
        "horizons": list(hs),
        "sarima": sarima_meta,
        "xgb_base": xgb_tuning["xgb_base"],
        "xgb_competitor": xgb_tuning["xgb_competitor"],
        "sarimax_exog": sx_tuning,
        "recursive_sarimax_exog": sx_rec_meta,
    }
    audit_report = audit_multi_horizon_dq19(
        raw_df,
        mart_df,
        pred_df,
        tuning_summary=tuning_summary,
        horizons=tuple(h for h in KEY_HORIZONS if h in hs) or (hs[-1],),
        recursive_pred_df=rec_pred_df,
        recursive_sarimax_meta=sx_rec_meta,
    )

    if output_dir is not None:
        out_path = Path(output_dir)
        _plot_multi_horizon_charts(mart_df, pred_df, metrics_df, future_df, out_path)
        _plot_direct_vs_recursive_charts(mart_df, pred_df, rec_pred_df, comparison_df, future_df, rec_future_df, out_path)

    return {
        "predictions_df": pred_df,
        "metrics_df": metrics_df,
        "future_df": future_df,
        "recursive_predictions_df": rec_pred_df,
        "recursive_metrics_df": rec_metrics_df,
        "recursive_future_df": rec_future_df,
        "comparison_df": comparison_df,
        "feature_importance_df": fi_df,
        "tuning_summary": tuning_summary,
        "audit_report": audit_report,
    }
