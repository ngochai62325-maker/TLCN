import numpy as np
import pandas as pd

from forecasting.mart import build_mart
from forecasting.multi_horizon import (
    ALL_MODELS,
    build_future_origin_features,
    build_horizon_dataset,
    run_multi_horizon_pipeline,
    shift_month_key,
)
from forecasting.naive import predict_naive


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


def test_horizon_dataset_alignment_and_future_origin():
    raw_df = _make_synthetic_raw()
    mart_df = build_mart(raw_df)

    for h in (1, 3, 6):
        h_df = build_horizon_dataset(mart_df, h)
        assert len(h_df) == 192 - (h - 1)
        assert (h_df["split"] == "test").sum() == 36
        assert (h_df.loc[h_df["split"] == "train", "month_key"] <= 202212).all()
        assert h_df["origin_month_key"].tolist() == [shift_month_key(int(m), -h) for m in h_df["month_key"]]
        assert (h_df["month_of_year"] == (h_df["month_key"] % 100)).all()
        assert np.allclose(h_df["y"] - h_df["y_anchor"], h_df["target_delta_h"], atol=1e-8, rtol=0)

        fut_row = build_future_origin_features(raw_df, h)
        assert int(fut_row["origin_month_key"].iloc[0]) == 202512
        assert int(fut_row["month_key"].iloc[0]) == shift_month_key(202512, h)
        assert int(fut_row["month_of_year"].iloc[0]) == fut_row["month_key"].iloc[0] % 100
        assert np.isclose(fut_row["y_anchor"].iloc[0], raw_df.loc[raw_df["month_key"] == 202512, "wb_vn5_usd_t"].iloc[0])


def test_multi_horizon_pipeline_dq19_and_future_intervals(tmp_path):
    raw_df = _make_synthetic_raw()
    mart_df = build_mart(raw_df)
    small_grid = {
        "max_depth": [2, 3],
        "learning_rate": [0.05],
        "n_estimators": [30],
        "min_child_weight": [3],
        "reg_alpha": [1.0],
        "reg_lambda": [5.0],
        "subsample": [0.8],
        "colsample_bytree": [0.8],
    }

    res = run_multi_horizon_pipeline(
        mart_df=mart_df,
        raw_df=raw_df,
        horizons=(1, 3, 6),
        n_splits=4,
        n_perm_repeats=5,
        param_grid=small_grid,
        output_dir=tmp_path,
    )

    pred_df = res["predictions_df"]
    fut_df = res["future_df"]
    audit = res["audit_report"]

    assert audit["overall_status"] == "PASS"
    assert audit["sarima_max_param_drift"] == 0.0
    for h_key in ("h1", "h3", "h6"):
        assert audit["gap_cv_checks"][h_key]["leakage_free"] is True
        assert audit["counterfactual_checks"][h_key]["xgb_competitor_diff_before"] == 0.0
        assert audit["counterfactual_checks"][h_key]["sarimax_exog_diff_before"] == 0.0
        assert audit["counterfactual_checks"][h_key]["xgb_competitor_diff_after"] > 0.0
        assert audit["counterfactual_checks"][h_key]["sarimax_exog_diff_after"] > 0.0

    # h=1 naive matches 1-step predict_naive exactly
    naive_h1 = pred_df[(pred_df["horizon"] == 1) & (pred_df["model_name"] == "naive")].sort_values("month_key")
    naive_1step = predict_naive(mart_df).sort_values("month_key")
    assert np.allclose(naive_h1["predicted_usd_t"], naive_1step["predicted_usd_t"], atol=1e-8)

    # Future 2026 forecast checks
    assert len(fut_df) == 3 * len(ALL_MODELS)
    assert np.isfinite(fut_df["predicted_usd_t"]).all() and (fut_df["predicted_usd_t"] > 0).all()
    assert (fut_df["lower_95"] <= fut_df["predicted_usd_t"]).all()
    assert (fut_df["predicted_usd_t"] <= fut_df["upper_95"]).all()
    assert (tmp_path / "fig_mh1_error_by_horizon.png").is_file()
    assert (tmp_path / "fig_mh2_actual_vs_pred_h3_h6.png").is_file()
    assert (tmp_path / "fig_mh3_future_forecast_2026_h1_h6.png").is_file()

    # Recursive multi-horizon & Direct-vs-Recursive comparison checks
    rec_pred_df = res["recursive_predictions_df"]
    rec_fut_df = res["recursive_future_df"]
    comp_df = res["comparison_df"]

    assert audit["recursive_checks"]["h1_direct_vs_recursive_max_diff"] <= 1e-5
    assert audit["recursive_checks"]["sarimax_exog_max_param_drift"] == 0.0
    for h_key in ("h1", "h3", "h6"):
        rcf = audit["recursive_checks"]["counterfactual_checks"][h_key]
        assert rcf["xgb_competitor_diff_before"] == 0.0 and rcf["xgb_competitor_diff_after"] > 0.0
        assert rcf["sarimax_exog_diff_before"] == 0.0 and rcf["sarimax_exog_diff_after"] > 0.0

    for m in ("naive", "sarima"):
        d_m = pred_df[pred_df["model_name"] == m].sort_values(["horizon", "month_key"])
        r_m = rec_pred_df[rec_pred_df["model_name"] == m].sort_values(["horizon", "month_key"])
        assert np.allclose(d_m["predicted_usd_t"], r_m["predicted_usd_t"], atol=1e-8)

    assert len(rec_fut_df) == 3 * len(ALL_MODELS)
    assert np.isfinite(rec_fut_df["predicted_usd_t"]).all() and (rec_fut_df["predicted_usd_t"] > 0).all()
    assert (rec_fut_df["lower_95"] <= rec_fut_df["predicted_usd_t"]).all()
    assert (rec_fut_df["predicted_usd_t"] <= rec_fut_df["upper_95"]).all()
    assert {"horizon", "model_name", "eval_period", "direct_mae", "recursive_mae", "delta_mae_rec_minus_dir", "winner"}.issubset(comp_df.columns)
    assert set(comp_df["winner"].unique()).issubset({"direct", "recursive", "tie"})
    assert (tmp_path / "fig_mh4_direct_vs_recursive_error.png").is_file()
    assert (tmp_path / "fig_mh5_direct_vs_recursive_h6_and_2026.png").is_file()
