import numpy as np
import pandas as pd
import pytest

from forecasting import challenger_models as ch_mod
from forecasting.metrics import validate_model_predictions
from jobs.forecasting.validate_model_predictions import EXPECTED_MONTHS


def _make_synthetic_mart():
    months = [y * 100 + m for y in range(2016, 2026) for m in range(1, 13)]
    n = len(months)
    rng = np.random.default_rng(11)
    y = 420.0 + np.cumsum(rng.normal(0.4, 7.0, size=n))
    df = pd.DataFrame({"month_key": months, "y": y})
    df["split"] = np.where(df["month_key"] <= 202212, "train", "test")
    df["y_lag_1"] = df["y"].shift(1)
    df["target_delta"] = df["y"] - df["y_lag_1"]
    for k in (2, 3, 6, 12):
        df[f"y_lag_{k}"] = df["y"].shift(k)
    for w in (3, 6, 12):
        df[f"y_roll_mean_{w}"] = df["y"].shift(1).rolling(w).mean()
        df[f"y_roll_std_{w}"] = df["y"].shift(1).rolling(w).std()
    df["month_of_year"] = df["month_key"] % 100
    df["urea_lag_1"] = 310.0 + rng.normal(0, 12.0, size=n)
    df["crude_oil_lag_1"] = 68.0 + rng.normal(0, 4.0, size=n)
    df["thai5_lag_1"] = df["y_lag_1"] + 18.0 + rng.normal(0, 3.0, size=n)
    df["india_parb_lag_1"] = df["y_lag_1"] - 25.0 + rng.normal(0, 3.0, size=n)
    df["pak5_lag_1"] = df["y_lag_1"] - 8.0 + rng.normal(0, 3.0, size=n)
    df["india_white_quote_missing_lag_1"] = (df["month_key"] >= 202307).astype(int)
    df["spread_vn_thai_lag_1"] = df["y_lag_1"] - df["thai5_lag_1"]
    df["spread_vn_india_lag_1"] = df["y_lag_1"] - df["india_parb_lag_1"]

    df = df.iloc[12:].reset_index(drop=True)
    df.loc[:4, ["india_parb_lag_1", "spread_vn_india_lag_1"]] = np.nan
    df.loc[2, "pak5_lag_1"] = np.nan
    return df


def test_sarimax_exog_zero_drift_and_no_future_leak():
    mart = _make_synthetic_mart()
    train_df = mart[mart["split"] == "train"].reset_index(drop=True)
    test_df = mart[mart["split"] == "test"].reset_index(drop=True)

    orig = ch_mod.fit_and_rollout_sarimax_exog(train_df, test_df, order=(1, 1, 0))
    assert orig["max_param_drift"] == 0.0
    assert len(orig["predictions"]) == len(test_df)
    assert np.all(orig["predictions"] > 0)

    corr_test = test_df.copy()
    corr_test.loc[6:, "y"] = 9999.0
    corr = ch_mod.fit_and_rollout_sarimax_exog(train_df, corr_test, order=(1, 1, 0))
    assert np.max(np.abs(orig["predictions"][:7] - corr["predictions"][:7])) == 0.0
    assert np.max(np.abs(orig["predictions"][7:] - corr["predictions"][7:])) > 0.0


def test_run_challenger_pipeline_end_to_end_and_reproducible():
    mart = _make_synthetic_mart()
    grids = {
        "huber": {
            "model__alpha": [1.0, 10.0],
            "model__epsilon": [1.35],
        }
    }
    pred1, metrics1, fi1, summary1 = ch_mod.run_challenger_pipeline(
        mart,
        selected_models=("sarimax_exog", "huber"),
        param_grids=grids,
        n_splits=3,
        n_perm_repeats=5,
    )
    pred2, _, _, _ = ch_mod.run_challenger_pipeline(
        mart,
        selected_models=("sarimax_exog", "huber"),
        param_grids=grids,
        n_splits=3,
        n_perm_repeats=5,
    )

    report = validate_model_predictions(
        pred1,
        mart,
        expected_models=("sarimax_exog", "huber"),
        expected_months=EXPECTED_MONTHS,
    )
    assert report["status"] == "PASS"
    assert report["n_rows"] == 72
    assert np.allclose(pred1["predicted_usd_t"], pred2["predicted_usd_t"], atol=1e-12, rtol=0)
    assert len(metrics1) == 6
    assert set(fi1["model_name"].unique()) == {"sarimax_exog", "huber"}
    assert set(summary1.keys()) == {"sarimax_exog", "huber"}


def test_screen_challenger_models_subset():
    mart = _make_synthetic_mart()
    screen_df = ch_mod.screen_challenger_models(
        mart,
        candidate_names=("sarimax_exog", "huber", "ridge"),
        n_splits=3,
    )
    assert len(screen_df) == 3
    assert set(screen_df["model_name"]) == {"sarimax_exog", "huber", "ridge"}
    assert screen_df["test_mae_2023_2025"].notna().all()
