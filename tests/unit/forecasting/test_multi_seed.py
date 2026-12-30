import numpy as np
import pandas as pd
import pytest

from forecasting.mart import build_mart
from forecasting.multi_seed import (
    DETERMINISTIC_MODELS,
    STOCHASTIC_MODELS,
    run_multi_seed_pipeline,
    validate_seeds,
)


def _make_synthetic_raw():
    months = [y * 100 + m for y in range(2009, 2026) for m in range(1, 13)]
    n = len(months)
    rng = np.random.default_rng(2026)
    y = 410.0 + np.cumsum(rng.normal(0.3, 6.5, size=n))
    df = pd.DataFrame({
        "month_key": months,
        "month_date": pd.to_datetime([f"{m}01" for m in months]).strftime("%Y-%m-%d"),
        "wb_vn5_usd_t": y,
        "wb_urea_usd_t": 300.0 + rng.normal(0, 15.0, size=n),
        "wb_crude_oil_usd_bbl": 65.0 + rng.normal(0, 5.0, size=n),
        "usda_vn5_usd_t": y + rng.normal(0, 4.0, size=n),
        "usda_thai5_usd_t": y + 15.0 + rng.normal(0, 4.0, size=n),
        "usda_india_broken5_usd_t": np.where(np.array(months) >= 202307, np.nan, y - 30.0),
        "usda_india_parb5_usd_t": np.where(np.array(months) <= 201106, np.nan, y - 22.0 + rng.normal(0, 3.0, size=n)),
        "usda_pak5_usd_t": np.where(np.array(months) == 201009, np.nan, y - 10.0 + rng.normal(0, 3.0, size=n)),
    })
    df.loc[df["month_key"] == 200903, "wb_vn5_usd_t"] = np.nan
    return df


def test_validate_seeds():
    assert validate_seeds((42, 7, 13)) == (42, 7, 13)
    with pytest.raises(ValueError, match="42"):
        validate_seeds((7, 13, 21))
    with pytest.raises(ValueError, match="trùng"):
        validate_seeds((42, 42, 7))
    with pytest.raises(ValueError, match="tối thiểu"):
        validate_seeds((42,))


def test_multi_seed_pipeline_stability_and_reproducibility():
    raw_df = _make_synthetic_raw()
    mart_df = build_mart(raw_df)
    small_grid = {
        "max_depth": [2, 3],
        "learning_rate": [0.05],
        "n_estimators": [25],
        "min_child_weight": [3],
        "reg_alpha": [1.0],
        "reg_lambda": [5.0],
        "subsample": [0.8],
        "colsample_bytree": [0.8],
    }

    res = run_multi_seed_pipeline(
        mart_df=mart_df,
        raw_df=raw_df,
        seeds=(42, 7, 13),
        horizons=(1, 3),
        n_splits=3,
        param_grid=small_grid,
        max_workers=1,
    )

    s1 = res["summary_1step_df"]
    smh = res["summary_mh_df"]
    assert set(smh["strategy"].unique()) == {"direct", "recursive"}
    assert set(smh["horizon"].unique()) == {1, 3}
    assert res["report"]["baseline_regression_status"] == "SKIPPED"

    for _, row in s1[s1["model_name"].isin(DETERMINISTIC_MODELS)].iterrows():
        assert row["is_stochastic"] is False or bool(row["is_stochastic"]) is False
        assert row["mae_std"] == 0.0
        assert row["rmse_std"] == 0.0
        assert row["mape_std"] == 0.0

    xgb_s1 = s1[s1["model_name"].isin(STOCHASTIC_MODELS)]
    assert xgb_s1["is_stochastic"].all()
    assert (xgb_s1["mae_min"] <= xgb_s1["mae_seed42"]).all()
    assert (xgb_s1["mae_seed42"] <= xgb_s1["mae_max"]).all()
    assert (xgb_s1["mae_std"] > 0).any()

    # Reproducibility check for seeds (42, 7)
    res_check = run_multi_seed_pipeline(
        mart_df=mart_df,
        raw_df=raw_df,
        seeds=(42, 7),
        horizons=(1, 3),
        n_splits=3,
        param_grid=small_grid,
        max_workers=1,
    )
    r_orig = res["runs_1step_df"][res["runs_1step_df"]["seed"].isin([42, 7])].sort_values(["seed", "eval_period", "model_name"]).reset_index(drop=True)
    r_new = res_check["runs_1step_df"].sort_values(["seed", "eval_period", "model_name"]).reset_index(drop=True)
    assert np.allclose(r_orig["mae"], r_new["mae"], atol=1e-8)
    assert np.allclose(r_orig["rmse"], r_new["rmse"], atol=1e-8)
    assert np.allclose(r_orig["mape"], r_new["mape"], atol=1e-8)
