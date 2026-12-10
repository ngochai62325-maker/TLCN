"""Mô hình dự báo giá gạo XGBoost theo 2 kịch bản (xgb_base và xgb_competitor)."""
from __future__ import annotations

import itertools
import numpy as np
import pandas as pd
from sklearn.inspection import permutation_importance
from sklearn.model_selection import TimeSeriesSplit
from xgboost import XGBRegressor

from forecasting.metrics import build_prediction_frame, evaluate_predictions, validate_predictions

BASE_FEATURES = [
    "y_lag_1", "y_lag_2", "y_lag_3", "y_lag_6", "y_lag_12",
    "y_roll_mean_3", "y_roll_mean_6", "y_roll_mean_12",
    "y_roll_std_3", "y_roll_std_6", "y_roll_std_12",
    "month_of_year", "urea_lag_1", "crude_oil_lag_1",
]
COMPETITOR_EXTRA_FEATURES = [
    "thai5_lag_1", "india_parb_lag_1", "pak5_lag_1",
    "india_white_quote_missing_lag_1", "spread_vn_thai_lag_1", "spread_vn_india_lag_1",
]
COMPETITOR_FEATURES = [*BASE_FEATURES, *COMPETITOR_EXTRA_FEATURES]
SCENARIOS = {"xgb_base": BASE_FEATURES, "xgb_competitor": COMPETITOR_FEATURES}

DEFAULT_PARAM_GRID = {
    "max_depth": [2, 3, 4],
    "learning_rate": [0.03, 0.05, 0.1],
    "n_estimators": [50, 100, 150],
    "min_child_weight": [3, 5],
    "reg_alpha": [0.0, 1.0],
    "reg_lambda": [1.0, 5.0],
    "subsample": [0.8],
    "colsample_bytree": [0.8],
}
RANDOM_STATE = 42


def _iter_param_grid(param_grid: dict):
    keys = list(param_grid.keys())
    for values in itertools.product(*(param_grid[k] for k in keys)):
        yield dict(zip(keys, values))


def _make_regressor(params: dict, random_state: int = RANDOM_STATE) -> XGBRegressor:
    return XGBRegressor(objective="reg:squarederror", random_state=random_state, n_jobs=1, tree_method="hist", **params)


def split_and_verify_mart(mart_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Tách tập train/test theo đúng trình tự thời gian và xác minh target_delta = y - y_lag_1."""
    df = mart_df.sort_values("month_key").reset_index(drop=True)
    train_df = df[df["split"] == "train"].copy().reset_index(drop=True)
    test_df = df[df["split"] == "test"].copy().reset_index(drop=True)
    assert len(train_df) > 0 and len(test_df) > 0, "Empty train or test split"
    assert train_df["month_key"].max() < test_df["month_key"].min(), "Chronological split violated"
    for name, sub in (("train", train_df), ("test", test_df)):
        assert np.allclose(sub["y"] - sub["y_lag_1"], sub["target_delta"], atol=1e-8, rtol=0), f"target_delta mismatch on {name}"
    return train_df, test_df


def tune_xgboost_timeseries(
    X_train: pd.DataFrame,
    y_train_delta: pd.Series,
    param_grid: dict | None = None,
    n_splits: int = 5,
    random_state: int = RANDOM_STATE,
) -> dict:
    """Tìm siêu tham số XGBoost bằng TimeSeriesSplit khép kín trên tập train."""
    grid = DEFAULT_PARAM_GRID if param_grid is None else param_grid
    splits = list(TimeSeriesSplit(n_splits=n_splits).split(X_train))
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
        "n_candidates": n_candidates,
    }


def extract_feature_importance(
    model: XGBRegressor,
    model_name: str,
    feature_cols: list[str],
    X_train: pd.DataFrame,
    y_train_delta: pd.Series,
    X_test: pd.DataFrame,
    y_test_delta: pd.Series,
    n_repeats: int = 30,
    random_state: int = RANDOM_STATE,
) -> pd.DataFrame:
    """Trích xuất Gain Importance và Permutation Importance trên cả train và test."""
    gain_map = model.get_booster().get_score(importance_type="gain")
    gains = np.array([float(gain_map.get(col, 0.0)) for col in feature_cols], dtype=float)
    total_gain = float(gains.sum())
    gain_shares = (gains / total_gain * 100.0) if total_gain > 0 else np.zeros_like(gains)

    kw = dict(scoring="neg_root_mean_squared_error", n_repeats=n_repeats, random_state=random_state, n_jobs=1)
    perm_train = permutation_importance(model, X_train, y_train_delta, **kw)
    perm_test = permutation_importance(model, X_test, y_test_delta, **kw)

    rows = [
        {
            "model_name": model_name,
            "feature": col,
            "feature_group": "competitor" if col in COMPETITOR_EXTRA_FEATURES else "base",
            "gain": round(float(gains[i]), 6),
            "gain_share_pct": round(float(gain_shares[i]), 4),
            "perm_train_rmse_mean": round(float(perm_train.importances_mean[i]), 6),
            "perm_train_rmse_std": round(float(perm_train.importances_std[i]), 6),
            "perm_test_rmse_mean": round(float(perm_test.importances_mean[i]), 6),
            "perm_test_rmse_std": round(float(perm_test.importances_std[i]), 6),
        }
        for i, col in enumerate(feature_cols)
    ]
    return pd.DataFrame(rows).sort_values(["model_name", "gain", "perm_test_rmse_mean"], ascending=[True, False, False]).reset_index(drop=True)


def run_xgboost_pipeline(
    mart_df: pd.DataFrame,
    param_grid: dict | None = None,
    n_splits: int = 5,
    n_perm_repeats: int = 30,
    random_state: int = RANDOM_STATE,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, dict]:
    """Chạy toàn bộ quy trình tune, fit, dự báo delta và tái tạo giá cho xgb_base và xgb_competitor."""
    train_df, test_df = split_and_verify_mart(mart_df)
    assert set(BASE_FEATURES).isdisjoint(set(COMPETITOR_EXTRA_FEATURES)), "Competitor leaked into base"

    pred_frames, fi_frames, tuning_summary = [], [], {}
    y_train_delta = train_df["target_delta"]
    y_test_delta = test_df["target_delta"]

    for model_name, feature_cols in SCENARIOS.items():
        X_train, X_test = train_df[feature_cols], test_df[feature_cols]
        tune_res = tune_xgboost_timeseries(X_train, y_train_delta, param_grid=param_grid, n_splits=n_splits, random_state=random_state)

        final_model = _make_regressor(tune_res["best_params"], random_state=random_state)
        final_model.fit(X_train, y_train_delta)

        # Dự báo 1 bước tới: y_hat(t) = y(t-1) + y_hat_delta(t)
        y_hat_price_test = test_df["y_lag_1"].to_numpy(dtype=float) + final_model.predict(X_test)
        train_rmse = float(np.sqrt(np.mean((y_train_delta.to_numpy(dtype=float) - final_model.predict(X_train)) ** 2)))

        pred_frames.append(build_prediction_frame(test_df["month_key"], model_name, test_df["y"], y_hat_price_test))
        fi_frames.append(
            extract_feature_importance(final_model, model_name, feature_cols, X_train, y_train_delta, X_test, y_test_delta, n_perm_repeats, random_state)
        )
        tuning_summary[model_name] = {
            "n_train_rows": len(train_df),
            "n_test_rows": len(test_df),
            "n_features": len(feature_cols),
            "features": feature_cols,
            "train_in_sample_rmse": round(train_rmse, 4),
            **tune_res,
        }

    pred_df = pd.concat(pred_frames, ignore_index=True)
    fi_df = pd.concat(fi_frames, ignore_index=True)
    validate_predictions(pred_df, mart_df, expected_models=("xgb_base", "xgb_competitor"))
    return pred_df, evaluate_predictions(pred_df), fi_df, tuning_summary
