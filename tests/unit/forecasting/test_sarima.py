"""Unit tests cho module dự báo giá gạo SARIMA trên chuỗi tổng hợp 48 tháng."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from forecasting.sarima import (
    check_stationarity,
    evaluate_metrics,
    fit_and_forecast,
    forecast_seasonal_naive,
    rolling_backtest_sarima,
    split_train_test,
)
from forecasting.summary import upsert_forecast_metrics, upsert_forecast_predictions


@pytest.fixture
def synthetic_seasonal_series() -> pd.Series:
    rng = np.random.default_rng(42)
    idx = pd.date_range("2022-01-01", periods=48, freq="MS")
    t = np.arange(48, dtype=float)
    values = 450.0 + 1.2 * t + 15.0 * np.sin(2.0 * np.pi * t / 12.0) + rng.normal(0.0, 2.0, size=48)
    return pd.Series(values, index=idx, name="synthetic_rice_price")


def test_check_stationarity_and_split(synthetic_seasonal_series):
    rng = np.random.default_rng(7)
    noise = pd.Series(rng.normal(0.0, 1.0, size=120), index=pd.date_range("2016-01-01", periods=120, freq="MS"))
    assert check_stationarity(noise)["adf_is_stationary"] is True
    assert isinstance(check_stationarity(synthetic_seasonal_series.diff().dropna())["is_stationary"], bool)

    train, test = split_train_test(synthetic_seasonal_series, test_months=12)
    assert len(train) == 36 and len(test) == 12 and train.index[-1] < test.index[0]
    with pytest.raises(ValueError):
        split_train_test(synthetic_seasonal_series, test_months=0)


def test_evaluate_metrics_and_seasonal_naive(synthetic_seasonal_series):
    idx = pd.date_range("2025-01-01", periods=4, freq="MS")
    metrics = evaluate_metrics(pd.Series([400.0, 500.0, 450.0, 550.0], index=idx), pd.Series([410.0, 490.0, 450.0, 530.0], index=idx))
    assert metrics["MAE"] == 10.0 and metrics["MAPE_pct"] > 0 and metrics["sMAPE_pct"] > 0

    train, _ = split_train_test(synthetic_seasonal_series, test_months=12)
    naive = forecast_seasonal_naive(train, horizon=12, m=12)
    assert len(naive) == 12 and np.allclose(naive.values, train.iloc[-12:].values)


def test_fit_forecast_and_rolling_backtest(synthetic_seasonal_series):
    fc_df, diag = fit_and_forecast(synthetic_seasonal_series, order=(1, 1, 0), seasonal_order=(0, 1, 0, 12), horizon=6, use_log=True)
    assert list(fc_df.columns) == ["month_start", "forecast", "lower_95", "upper_95"] and len(fc_df) == 6
    assert (fc_df["lower_95"] < fc_df["forecast"]).all() and (fc_df["forecast"] < fc_df["upper_95"]).all()
    assert 0.0 <= diag["ljung_box_pvalue"] <= 1.0

    rolling_pred = rolling_backtest_sarima(synthetic_seasonal_series, test_months=12, order=(1, 1, 0), seasonal_order=(0, 1, 0, 12))
    assert len(rolling_pred) == 12 and rolling_pred.isna().sum() == 0 and (rolling_pred > 0).all()


def test_idempotent_upsert_preserves_other_models(tmp_path):
    pred_csv, metrics_csv = tmp_path / "forecast_predictions.csv", tmp_path / "forecast_metrics.csv"
    pd.DataFrame([
        {"month_key": 202501, "model_name": "naive", "split": "test", "actual_usd_t": 447.27, "predicted_usd_t": 495.67, "error_usd_t": -48.4, "abs_pct_error": 10.82},
        {"month_key": 202501, "model_name": "xgb_base", "split": "test", "actual_usd_t": 447.27, "predicted_usd_t": 483.53, "error_usd_t": -36.26, "abs_pct_error": 8.11},
    ]).to_csv(pred_csv, index=False)
    pd.DataFrame([
        {"model_name": "naive", "eval_period": "2023-2025", "n_months": 36, "mae": 14.7094, "rmse": 20.1049, "mape": 3.0078},
        {"model_name": "xgb_base", "eval_period": "2023-2025", "n_months": 36, "mae": 15.6914, "rmse": 21.4475, "mape": 3.162},
    ]).to_csv(metrics_csv, index=False)

    sarima_p = pd.DataFrame([{"month_key": 202501, "model_name": "sarima", "split": "test", "actual_usd_t": 447.27, "predicted_usd_t": 460.0, "error_usd_t": -12.73, "abs_pct_error": 2.85}])
    sarima_m = pd.DataFrame([{"model_name": "sarima", "eval_period": "2023-2025", "n_months": 36, "mae": 13.5, "rmse": 19.0, "mape": 2.8}])

    assert upsert_forecast_predictions(pred_csv, sarima_p)["model_name"].tolist() == ["naive", "sarima", "xgb_base"]
    assert upsert_forecast_predictions(pred_csv, sarima_p)["model_name"].tolist() == ["naive", "sarima", "xgb_base"]
    assert upsert_forecast_metrics(metrics_csv, sarima_m)["model_name"].tolist() == ["naive", "sarima", "xgb_base"]
    assert upsert_forecast_metrics(metrics_csv, sarima_m)["model_name"].tolist() == ["naive", "sarima", "xgb_base"]
