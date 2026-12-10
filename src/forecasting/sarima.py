"""Mô hình chuỗi thời gian thống kê Seasonal Naive và SARIMA theo quy trình Box-Jenkins."""
from __future__ import annotations

import itertools
import warnings
import numpy as np
import pandas as pd
from statsmodels.stats.diagnostic import acorr_ljungbox
from statsmodels.tsa.statespace.sarimax import SARIMAX
from statsmodels.tsa.stattools import adfuller, kpss

from forecasting.metrics import compute_error_metrics


def check_stationarity(series: pd.Series) -> dict:
    """Bước 1 Box-Jenkins: Kiểm định tính dừng bằng cặp ADF và KPSS."""
    clean = series.dropna().astype(float)
    adf_stat, adf_p, _, adf_nobs, _, _ = adfuller(clean, autolag="AIC")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        kpss_stat, kpss_p, _, _ = kpss(clean, regression="c", nlags="auto")

    adf_ok, kpss_ok = bool(adf_p < 0.05), bool(kpss_p >= 0.05)
    if adf_ok and kpss_ok:
        conclusion = "Chuỗi DỪNG (ADF p < 0.05 và KPSS p >= 0.05)."
    elif not adf_ok and not kpss_ok:
        conclusion = "Chuỗi KHÔNG DỪNG (cần lấy sai phân d=1 để khử xu hướng)."
    else:
        conclusion = "Chuỗi bán dừng / có xu hướng cục bộ (nên lấy sai phân d=1)."

    return {
        "n_obs": int(adf_nobs),
        "adf_stat": round(float(adf_stat), 4),
        "adf_pvalue": round(float(adf_p), 4),
        "adf_is_stationary": adf_ok,
        "kpss_stat": round(float(kpss_stat), 4),
        "kpss_pvalue": round(float(kpss_p), 4),
        "kpss_is_stationary": kpss_ok,
        "is_stationary": adf_ok and kpss_ok,
        "conclusion": conclusion,
    }


def split_train_test(series: pd.Series, test_months: int = 12) -> tuple[pd.Series, pd.Series]:
    """Bước 2: Chia tập Train và Test theo đúng thứ tự thời gian."""
    if test_months <= 0 or test_months >= len(series):
        raise ValueError(f"test_months={test_months} không hợp lệ với chuỗi dài {len(series)} tháng")
    return series.iloc[:-test_months].copy(), series.iloc[-test_months:].copy()


def evaluate_metrics(y_true: pd.Series, y_pred: pd.Series) -> dict:
    """Tính MAE, RMSE, MAPE (%), sMAPE (%) trên thang đo giá gốc."""
    df = pd.DataFrame({"actual": y_true, "pred": y_pred}).dropna()
    m = compute_error_metrics(df["actual"], df["pred"])
    return {
        "MAE": round(m["mae"], 2),
        "RMSE": round(m["rmse"], 2),
        "MAPE_pct": round(m["mape"], 2),
        "sMAPE_pct": round(m["smape"], 2),
    }


def forecast_seasonal_naive(train: pd.Series, horizon: int, m: int = 12) -> pd.Series:
    """Baseline Seasonal Naive: dự báo giá tháng t bằng giá đúng tháng đó năm trước (t - 12)."""
    last_season = train.dropna().iloc[-m:].to_numpy(dtype=float)
    values = np.tile(last_season, int(np.ceil(horizon / m)))[:horizon]
    future_idx = pd.date_range(train.index[-1] + pd.DateOffset(months=1), periods=horizon, freq="MS")
    return pd.Series(values, index=future_idx, name="seasonal_naive")


def grid_search_sarima(
    train: pd.Series,
    p_vals: tuple = (0, 1, 2),
    d_vals: tuple = (1,),
    q_vals: tuple = (0, 1, 2),
    P_vals: tuple = (0, 1),
    D_vals: tuple = (0, 1),
    Q_vals: tuple = (0, 1),
    m: int = 12,
    use_log: bool = True,
) -> dict:
    """Bước 3 Box-Jenkins: Tìm lưới tham số SARIMA(p,d,q)(P,D,Q,m) có AIC thấp nhất trên tập train."""
    y = np.log(train.astype(float)) if use_log else train.astype(float)
    records = []
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        for order in itertools.product(p_vals, d_vals, q_vals):
            for s_order in ((P, D, Q, m) for P, D, Q in itertools.product(P_vals, D_vals, Q_vals)):
                try:
                    res = SARIMAX(
                        y, order=order, seasonal_order=s_order,
                        enforce_stationarity=False, enforce_invertibility=False,
                    ).fit(disp=False, maxiter=100)
                    if np.isfinite(res.aic) and np.isfinite(res.bic):
                        records.append({
                            "order": order, "seasonal_order": s_order,
                            "AIC": round(float(res.aic), 2), "BIC": round(float(res.bic), 2),
                        })
                except Exception:
                    continue

    if not records:
        raise RuntimeError("Không hội tụ được cấu hình SARIMA nào trên tập train")
    ranking = pd.DataFrame(records).sort_values(["AIC", "BIC"]).reset_index(drop=True)
    best = ranking.iloc[0]
    return {
        "best_order": tuple(best["order"]),
        "best_seasonal_order": tuple(best["seasonal_order"]),
        "best_aic": float(best["AIC"]),
        "best_bic": float(best["BIC"]),
        "total_evaluated": len(ranking),
        "top_5": ranking.head(5),
        "top_10": ranking.head(10),
    }


def fit_and_forecast(
    series: pd.Series,
    order: tuple,
    seasonal_order: tuple,
    horizon: int = 12,
    use_log: bool = True,
) -> tuple[pd.DataFrame, dict]:
    """Bước 4 Box-Jenkins: Ước lượng SARIMA, kiểm định phần dư Ljung-Box và dự báo tương lai."""
    y = np.log(series.astype(float)) if use_log else series.astype(float)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        res = SARIMAX(
            y, order=order, seasonal_order=seasonal_order,
            enforce_stationarity=False, enforce_invertibility=False,
        ).fit(disp=False, maxiter=150)
        pred_res = res.get_forecast(steps=horizon)
        point_raw = pred_res.predicted_mean.to_numpy(dtype=float)
        conf_df = pred_res.conf_int(alpha=0.05)

    lower_raw, upper_raw = conf_df.iloc[:, 0].to_numpy(dtype=float), conf_df.iloc[:, 1].to_numpy(dtype=float)
    point, lower, upper = (np.exp(point_raw), np.exp(lower_raw), np.exp(upper_raw)) if use_log else (point_raw, lower_raw, upper_raw)
    future_idx = pd.date_range(series.index[-1] + pd.DateOffset(months=1), periods=horizon, freq="MS")

    burn_in = max(1, int(getattr(res, "loglikelihood_burn", 0)), order[0] + order[1] + seasonal_order[1] * seasonal_order[3])
    clean_resid = res.resid.iloc[burn_in:].dropna()
    lag = min(12, max(1, len(clean_resid) // 3))
    lb_pvalue = float(acorr_ljungbox(clean_resid, lags=[lag], return_df=True)["lb_pvalue"].iloc[0])

    forecast_df = pd.DataFrame({
        "month_start": future_idx,
        "forecast": np.round(point, 2),
        "lower_95": np.round(lower, 2),
        "upper_95": np.round(upper, 2),
    }, index=future_idx)
    diagnostics = {
        "order": tuple(order), "seasonal_order": tuple(seasonal_order), "use_log": bool(use_log),
        "aic": round(float(res.aic), 2), "bic": round(float(res.bic), 2),
        "ljung_box_lag": int(lag), "ljung_box_pvalue": round(lb_pvalue, 4),
        "residuals_white_noise": bool(lb_pvalue >= 0.05),
        "resid_mean": round(float(clean_resid.mean()), 5),
        "resid_std": round(float(clean_resid.std()), 5),
        "fitted_result": res,
    }
    return forecast_df, diagnostics


def rolling_backtest_sarima(
    series: pd.Series,
    test_months: int,
    order: tuple,
    seasonal_order: tuple,
    use_log: bool = True,
    round_decimals: int | None = 2,
) -> pd.Series:
    """Backtest cuốn chiếu 1 bước (refit=False): cập nhật giá thực tế vào bộ lọc Kalman để dự báo t+1."""
    train, test = split_train_test(series, test_months=test_months)
    y_train = np.log(train.astype(float)) if use_log else train.astype(float)
    y_test = np.log(test.astype(float)) if use_log else test.astype(float)

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        res = SARIMAX(
            y_train, order=order, seasonal_order=seasonal_order,
            enforce_stationarity=False, enforce_invertibility=False,
        ).fit(disp=False, maxiter=150)
        preds = []
        for i in range(len(test)):
            step_pred = float(res.forecast(steps=1).iloc[0])
            preds.append(float(np.exp(step_pred)) if use_log else step_pred)
            if i < len(test) - 1:
                res = res.append(y_test.iloc[i : i + 1], refit=False)

    arr = np.round(preds, round_decimals) if round_decimals is not None else np.asarray(preds, dtype=float)
    return pd.Series(arr, index=test.index, name="rolling_1step_pred")


def run_sarima_pipeline(series: pd.Series, test_months: int = 12, horizon: int = 12, use_log: bool = True) -> dict:
    """Chạy trọn bộ quy trình SARIMA: kiểm định tính dừng -> chọn bậc AIC -> backtest -> dự báo tương lai."""
    train, test = split_train_test(series, test_months=test_months)
    log_train = np.log(train.dropna().astype(float))
    stationarity = {
        "raw_level": check_stationarity(train),
        "log_level": check_stationarity(log_train),
        "log_diff_1": check_stationarity(log_train.diff().dropna()),
    }

    search = grid_search_sarima(train, use_log=use_log)
    best_order, best_seasonal = search["best_order"], search["best_seasonal_order"]

    bt_df, bt_diag = fit_and_forecast(train, best_order, best_seasonal, horizon=len(test), use_log=use_log)
    rolling_pred = rolling_backtest_sarima(series, test_months=test_months, order=best_order, seasonal_order=best_seasonal, use_log=use_log)
    naive_pred = forecast_seasonal_naive(train, horizon=len(test))

    backtest_table = pd.DataFrame({
        "month_start": test.index,
        "actual": test.values,
        "rolling_1step_pred": rolling_pred.values,
        "sarima_pred": bt_df["forecast"].values,
        "lower_95": bt_df["lower_95"].values,
        "upper_95": bt_df["upper_95"].values,
        "seasonal_naive_pred": naive_pred.values,
    }, index=test.index)

    future_df, full_diag = fit_and_forecast(series, best_order, best_seasonal, horizon=horizon, use_log=use_log)
    return {
        "stationarity": stationarity,
        "train": train,
        "test": test,
        "grid_search": search,
        "best_order": best_order,
        "best_seasonal_order": best_seasonal,
        "backtest_df": backtest_table,
        "backtest_diagnostics": bt_diag,
        "rolling_1step_metrics": evaluate_metrics(test, rolling_pred),
        "sarima_metrics": evaluate_metrics(test, bt_df["forecast"]),
        "seasonal_naive_metrics": evaluate_metrics(test, naive_pred),
        "future_forecast_df": future_df,
        "full_diagnostics": full_diag,
    }
