"""Sàng lọc và huấn luyện các mô hình dự báo chuỗi thời gian độ phức tạp thấp cạnh tranh với XGBoost."""
from __future__ import annotations

import itertools
import warnings
import numpy as np
import pandas as pd
from sklearn.ensemble import ExtraTreesRegressor, HistGradientBoostingRegressor
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.linear_model import BayesianRidge, ElasticNet, HuberRegressor, Ridge
from sklearn.model_selection import TimeSeriesSplit
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.svm import SVR
from statsmodels.tsa.statespace.sarimax import SARIMAX

from forecasting.metrics import (
    build_prediction_frame,
    evaluate_predictions,
    validate_predictions,
)
from forecasting.xgboost_model import COMPETITOR_FEATURES, RANDOM_STATE

SARIMAX_EXOG_FEATURES = ["thai5_lag_1", "pak5_lag_1", "india_parb_lag_1"]
SARIMAX_EXOG_ORDERS = (
    (1, 1, 0),
    (0, 1, 1),
    (1, 1, 1),
    (2, 1, 0),
    (2, 1, 1),
)

ALL_CANDIDATES = (
    "sarimax_exog",
    "huber",
    "ridge",
    "elasticnet",
    "bayesian_ridge",
    "svr",
    "extra_trees",
    "hist_gbm",
    "lightgbm",
)

DEFAULT_SELECTED_MODELS = ("sarimax_exog", "huber")

CANDIDATE_SPECS = {
    "sarimax_exog": {
        "family": "time_series_exog",
        "complexity_tier": "very_low",
        "orders": SARIMAX_EXOG_ORDERS,
    },
    "ridge": {
        "family": "linear_l2",
        "complexity_tier": "very_low",
        "param_grid": {
            "model__alpha": [0.1, 1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 200.0, 500.0, 1000.0],
        },
    },
    "elasticnet": {
        "family": "linear_l1_l2",
        "complexity_tier": "very_low",
        "param_grid": {
            "model__alpha": [0.05, 0.1, 0.5, 1.0, 5.0],
            "model__l1_ratio": [0.1, 0.3, 0.5, 0.7, 0.9],
        },
    },
    "huber": {
        "family": "linear_robust",
        "complexity_tier": "very_low",
        "param_grid": {
            "model__alpha": [0.1, 1.0, 10.0, 50.0, 100.0],
            "model__epsilon": [1.1, 1.35, 1.75],
        },
    },
    "bayesian_ridge": {
        "family": "linear_bayes",
        "complexity_tier": "very_low",
        "param_grid": {
            "model__alpha_1": [1e-6, 1e-3],
            "model__lambda_1": [1e-6, 1e-3],
        },
    },
    "svr": {
        "family": "kernel_svm",
        "complexity_tier": "low",
        "param_grid": {
            "model__kernel": ["linear", "rbf"],
            "model__C": [0.5, 1.0, 5.0, 10.0, 25.0],
            "model__epsilon": [0.5, 1.0, 2.0, 5.0],
        },
    },
    "extra_trees": {
        "family": "tree_bagging",
        "complexity_tier": "low_medium",
        "param_grid": {
            "model__max_depth": [3, 4, 5],
            "model__n_estimators": [50, 100],
            "model__min_samples_leaf": [3, 5],
        },
    },
    "hist_gbm": {
        "family": "tree_boosting",
        "complexity_tier": "medium",
        "param_grid": {
            "max_depth": [2, 3, 4],
            "learning_rate": [0.03, 0.05],
            "max_iter": [50, 100],
            "min_samples_leaf": [5, 10],
            "l2_regularization": [1.0, 5.0],
        },
    },
    "lightgbm": {
        "family": "tree_boosting",
        "complexity_tier": "medium",
        "param_grid": {
            "max_depth": [2, 3],
            "num_leaves": [4, 7],
            "learning_rate": [0.03, 0.05],
            "n_estimators": [50, 100],
            "min_child_samples": [5, 10],
            "reg_lambda": [1.0, 5.0],
            "subsample": [0.8],
            "colsample_bytree": [0.8],
        },
    },
}


def _iter_param_grid(param_grid: dict):
    keys = list(param_grid.keys())
    for values in itertools.product(*(param_grid[k] for k in keys)):
        yield dict(zip(keys, values))


def make_challenger_estimator(
    model_name: str,
    params: dict | None = None,
    random_state: int = RANDOM_STATE,
):
    """Khởi tạo estimator hoặc sklearn Pipeline tương ứng với từng ứng viên tabular."""
    params = dict(params or {})
    if model_name == "ridge":
        est = Pipeline([
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
            ("model", Ridge()),
        ])
    elif model_name == "elasticnet":
        est = Pipeline([
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
            ("model", ElasticNet(max_iter=5000, random_state=random_state)),
        ])
    elif model_name == "huber":
        est = Pipeline([
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
            ("model", HuberRegressor(max_iter=2000)),
        ])
    elif model_name == "bayesian_ridge":
        est = Pipeline([
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
            ("model", BayesianRidge()),
        ])
    elif model_name == "svr":
        est = Pipeline([
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
            ("model", SVR()),
        ])
    elif model_name == "extra_trees":
        est = Pipeline([
            ("imputer", SimpleImputer(strategy="median")),
            ("model", ExtraTreesRegressor(random_state=random_state, n_jobs=1)),
        ])
    elif model_name == "hist_gbm":
        est = HistGradientBoostingRegressor(random_state=random_state)
    elif model_name == "lightgbm":
        from lightgbm import LGBMRegressor

        est = LGBMRegressor(
            random_state=random_state,
            n_jobs=1,
            verbose=-1,
            subsample_freq=1,
        )
    else:
        raise ValueError(f"Unknown tabular challenger model: {model_name}")

    if params:
        est.set_params(**params)
    return est


def _count_complexity_units(estimator) -> int:
    core = estimator.named_steps["model"] if isinstance(estimator, Pipeline) else estimator
    if hasattr(core, "coef_"):
        return int(np.sum(np.abs(np.asarray(core.coef_).ravel()) > 1e-8)) + 1
    if hasattr(core, "support_vectors_"):
        return int(len(core.support_vectors_))
    if hasattr(core, "estimators_"):
        return int(len(core.estimators_))
    if hasattr(core, "n_iter_"):
        return int(core.n_iter_)
    if hasattr(core, "n_estimators_"):
        return int(core.n_estimators_)
    return 0


def tune_challenger_timeseries(
    model_name: str,
    X_train: pd.DataFrame,
    y_train_delta: pd.Series,
    param_grid: dict | None = None,
    n_splits: int = 5,
    random_state: int = RANDOM_STATE,
) -> dict:
    """Chọn siêu tham số bằng TimeSeriesSplit tuyệt đối chỉ trên tập train."""
    if model_name not in CANDIDATE_SPECS or model_name == "sarimax_exog":
        raise ValueError(f"Unknown tabular challenger model: {model_name}")

    grid = CANDIDATE_SPECS[model_name]["param_grid"] if param_grid is None else param_grid
    tscv = TimeSeriesSplit(n_splits=n_splits)
    splits = list(tscv.split(X_train))

    best_params = None
    best_cv_rmse = float("inf")
    best_cv_mae = float("inf")
    n_candidates = 0

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        for params in _iter_param_grid(grid):
            n_candidates += 1
            fold_rmses = []
            fold_maes = []
            for tr_idx, va_idx in splits:
                est = make_challenger_estimator(model_name, params, random_state=random_state)
                est.fit(X_train.iloc[tr_idx], y_train_delta.iloc[tr_idx])
                preds = est.predict(X_train.iloc[va_idx])
                err = y_train_delta.iloc[va_idx].to_numpy(dtype=float) - preds
                fold_rmses.append(float(np.sqrt(np.mean(err ** 2))))
                fold_maes.append(float(np.mean(np.abs(err))))

            mean_rmse = float(np.mean(fold_rmses))
            mean_mae = float(np.mean(fold_maes))
            if mean_rmse < best_cv_rmse:
                best_cv_rmse = mean_rmse
                best_cv_mae = mean_mae
                best_params = params

    return {
        "best_params": best_params,
        "cv_rmse": round(best_cv_rmse, 4),
        "cv_mae": round(best_cv_mae, 4),
        "n_splits": n_splits,
        "n_candidates": n_candidates,
    }


def fit_and_rollout_sarimax_exog(
    train_df: pd.DataFrame,
    test_df: pd.DataFrame,
    exog_cols: list[str] | tuple[str, ...] = SARIMAX_EXOG_FEATURES,
    orders: tuple[tuple[int, int, int], ...] = SARIMAX_EXOG_ORDERS,
    order: tuple[int, int, int] | None = None,
    maxiter: int = 200,
) -> dict:
    """Fit SARIMAX trên log(y) với biến đối thủ ngoại sinh chỉ trên train và cuộn 1 bước (refit=False)."""
    cols = list(exog_cols)
    imp = SimpleImputer(strategy="median").fit(train_df[cols])
    sc = StandardScaler().fit(imp.transform(train_df[cols]))
    ex_train = sc.transform(imp.transform(train_df[cols]))
    ex_test = sc.transform(imp.transform(test_df[cols]))

    y_train_log = np.log(train_df["y"].to_numpy(dtype=float))
    y_test_log = np.log(test_df["y"].to_numpy(dtype=float))

    best_res = None
    best_order = tuple(order) if order is not None else None
    best_aic = float("inf")
    candidates_tried = 0

    candidate_orders = (tuple(order),) if order is not None else orders
    for cand in candidate_orders:
        candidates_tried += 1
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
                converged = bool(res.mle_retvals.get("converged", True))
                if not converged or caught:
                    continue
                if float(res.aic) < best_aic:
                    best_aic = float(res.aic)
                    best_order = tuple(cand)
                    best_res = res
            except Exception:
                continue

    if best_res is None:
        raise RuntimeError("No converged SARIMAX-Exog model found on train set")

    # Đánh giá fitted in-sample trên thang giá USD/t (bỏ qua các kỳ burn-in Kalman)
    fitted_price_train = np.exp(np.asarray(best_res.fittedvalues, dtype=float))
    actual_price_train = train_df["y"].to_numpy(dtype=float)
    burn_in = max(
        1,
        int(getattr(best_res, "loglikelihood_burn", 0)),
        best_order[0] + best_order[1],
    )
    train_err = actual_price_train[burn_in:] - fitted_price_train[burn_in:]
    train_rmse = float(np.sqrt(np.mean(train_err ** 2)))

    frozen_params = np.asarray(best_res.params, dtype=float).copy()
    cur_res = best_res
    preds = []
    max_param_drift = 0.0

    for i in range(len(test_df)):
        ex_row = ex_test[i : i + 1]
        fc_log = float(cur_res.get_forecast(steps=1, exog=ex_row).predicted_mean[0])
        preds.append(float(np.exp(fc_log)))
        if i < len(test_df) - 1:
            cur_res = cur_res.append([y_test_log[i]], exog=ex_row, refit=False)
            drift = float(np.max(np.abs(np.asarray(cur_res.params, dtype=float) - frozen_params)))
            max_param_drift = max(max_param_drift, drift)

    exog_coefs = {
        col: float(best_res.params[idx])
        for idx, col in enumerate(cols)
    }

    return {
        "predictions": np.asarray(preds, dtype=float),
        "best_order": list(best_order),
        "aic": round(float(best_res.aic), 4),
        "bic": round(float(best_res.bic), 4),
        "n_candidates": candidates_tried,
        "n_complexity_units": int(len(best_res.params) - 1),
        "max_param_drift": max_param_drift,
        "train_in_sample_rmse": round(train_rmse, 4),
        "exog_cols": cols,
        "exog_coefs": exog_coefs,
        "param_names": list(best_res.param_names),
        "params": [round(float(v), 6) for v in best_res.params],
    }


def _extract_native_signal(estimator, feature_cols: list[str]) -> np.ndarray:
    core = estimator.named_steps["model"] if isinstance(estimator, Pipeline) else estimator
    if hasattr(core, "coef_"):
        coef = np.asarray(core.coef_, dtype=float).ravel()
        return np.abs(coef) if coef.shape[0] == len(feature_cols) else np.zeros(len(feature_cols))
    if hasattr(core, "feature_importances_"):
        imp = np.asarray(core.feature_importances_, dtype=float).ravel()
        return imp if imp.shape[0] == len(feature_cols) else np.zeros(len(feature_cols))
    return np.zeros(len(feature_cols), dtype=float)


def extract_challenger_importance(
    model,
    model_name: str,
    feature_cols: list[str],
    X_train: pd.DataFrame,
    y_train_delta: pd.Series,
    X_test: pd.DataFrame,
    y_test_delta: pd.Series,
    n_repeats: int = 30,
    random_state: int = RANDOM_STATE,
) -> pd.DataFrame:
    """Trích xuất tín hiệu trọng số/cây nội tại và Permutation Importance trên train/test."""
    native_signal = _extract_native_signal(model, feature_cols)
    total_signal = float(native_signal.sum())
    signal_share = (native_signal / total_signal * 100.0) if total_signal > 0 else np.zeros_like(native_signal)

    perm_train = permutation_importance(
        model,
        X_train,
        y_train_delta,
        scoring="neg_root_mean_squared_error",
        n_repeats=n_repeats,
        random_state=random_state,
        n_jobs=1,
    )
    perm_test = permutation_importance(
        model,
        X_test,
        y_test_delta,
        scoring="neg_root_mean_squared_error",
        n_repeats=n_repeats,
        random_state=random_state,
        n_jobs=1,
    )

    rows = []
    for idx, col in enumerate(feature_cols):
        group = (
            "competitor"
            if any(tok in col.lower() for tok in ("thai", "india", "pak", "spread"))
            else "base"
        )
        rows.append(
            {
                "model_name": model_name,
                "feature": col,
                "feature_group": group,
                "native_signal": round(float(native_signal[idx]), 6),
                "native_share_pct": round(float(signal_share[idx]), 4),
                "perm_train_rmse_mean": round(float(perm_train.importances_mean[idx]), 6),
                "perm_train_rmse_std": round(float(perm_train.importances_std[idx]), 6),
                "perm_test_rmse_mean": round(float(perm_test.importances_mean[idx]), 6),
                "perm_test_rmse_std": round(float(perm_test.importances_std[idx]), 6),
            }
        )

    return pd.DataFrame(rows).sort_values(
        ["model_name", "perm_test_rmse_mean", "native_share_pct"],
        ascending=[True, False, False],
    ).reset_index(drop=True)


def _extract_sarimax_exog_importance(exog_res: dict) -> pd.DataFrame:
    cols = exog_res["exog_cols"]
    signals = np.array([abs(float(exog_res["exog_coefs"][c])) for c in cols], dtype=float)
    total = float(signals.sum())
    shares = (signals / total * 100.0) if total > 0 else np.zeros_like(signals)
    rows = []
    for idx, col in enumerate(cols):
        rows.append(
            {
                "model_name": "sarimax_exog",
                "feature": col,
                "feature_group": "competitor",
                "native_signal": round(float(signals[idx]), 6),
                "native_share_pct": round(float(shares[idx]), 4),
                "perm_train_rmse_mean": 0.0,
                "perm_train_rmse_std": 0.0,
                "perm_test_rmse_mean": 0.0,
                "perm_test_rmse_std": 0.0,
            }
        )
    return pd.DataFrame(rows).sort_values(
        ["model_name", "native_share_pct"], ascending=[True, False]
    ).reset_index(drop=True)


def _split_and_verify_mart(mart_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    df = mart_df.sort_values("month_key").reset_index(drop=True)
    train_df = df[df["split"] == "train"].copy().reset_index(drop=True)
    test_df = df[df["split"] == "test"].copy().reset_index(drop=True)

    assert len(train_df) > 0 and len(test_df) > 0, "Empty train or test split"
    assert train_df["month_key"].max() < test_df["month_key"].min(), "Chronological split violated"
    assert np.allclose(
        train_df["y"] - train_df["y_lag_1"], train_df["target_delta"], atol=1e-8, rtol=0
    ), "target_delta mismatch on train"
    assert np.allclose(
        test_df["y"] - test_df["y_lag_1"], test_df["target_delta"], atol=1e-8, rtol=0
    ), "target_delta mismatch on test"
    return train_df, test_df


def screen_challenger_models(
    mart_df: pd.DataFrame,
    candidate_names: tuple[str, ...] | list[str] | None = None,
    feature_cols: list[str] | None = None,
    n_splits: int = 5,
    random_state: int = RANDOM_STATE,
) -> pd.DataFrame:
    """Sàng lọc toàn bộ ứng viên theo cùng chuẩn trên tập train."""
    train_df, test_df = _split_and_verify_mart(mart_df)
    cols = list(COMPETITOR_FEATURES if feature_cols is None else feature_cols)
    names = list(ALL_CANDIDATES if candidate_names is None else candidate_names)

    X_train = train_df[cols]
    y_train_delta = train_df["target_delta"]
    X_test = test_df[cols]

    rows = []
    for name in names:
        spec = CANDIDATE_SPECS[name]
        if name == "sarimax_exog":
            exog_res = fit_and_rollout_sarimax_exog(train_df, test_df)
            pred_frame = build_prediction_frame(
                month_key=test_df["month_key"],
                model_name=name,
                actual_usd_t=test_df["y"],
                predicted_usd_t=exog_res["predictions"],
            )
            metrics = evaluate_predictions(pred_frame).set_index("eval_period")
            rows.append(
                {
                    "model_name": name,
                    "family": spec["family"],
                    "complexity_tier": spec["complexity_tier"],
                    "n_features": len(exog_res["exog_cols"]),
                    "n_complexity_units": exog_res["n_complexity_units"],
                    "n_candidates_tuned": exog_res["n_candidates"],
                    "cv_rmse": np.nan,
                    "cv_mae": np.nan,
                    "train_rmse": exog_res["train_in_sample_rmse"],
                    "test_mae_2023_2025": float(metrics.loc["2023-2025", "mae"]),
                    "test_rmse_2023_2025": float(metrics.loc["2023-2025", "rmse"]),
                    "test_mape_2023_2025": float(metrics.loc["2023-2025", "mape"]),
                    "test_mae_2023": float(metrics.loc["2023", "mae"]),
                    "test_mae_2024_2025": float(metrics.loc["2024-2025", "mae"]),
                    "best_params": repr({"order": exog_res["best_order"], "aic": exog_res["aic"]}),
                }
            )
            continue

        tune_res = tune_challenger_timeseries(
            model_name=name,
            X_train=X_train,
            y_train_delta=y_train_delta,
            n_splits=n_splits,
            random_state=random_state,
        )
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            final_model = make_challenger_estimator(
                name, tune_res["best_params"], random_state=random_state
            )
            final_model.fit(X_train, y_train_delta)

        y_hat_delta_train = final_model.predict(X_train)
        train_rmse = float(
            np.sqrt(np.mean((y_train_delta.to_numpy(dtype=float) - y_hat_delta_train) ** 2))
        )

        y_hat_price_test = test_df["y_lag_1"].to_numpy(dtype=float) + final_model.predict(X_test)
        pred_frame = build_prediction_frame(
            month_key=test_df["month_key"],
            model_name=name,
            actual_usd_t=test_df["y"],
            predicted_usd_t=y_hat_price_test,
        )
        metrics = evaluate_predictions(pred_frame).set_index("eval_period")

        rows.append(
            {
                "model_name": name,
                "family": spec["family"],
                "complexity_tier": spec["complexity_tier"],
                "n_features": len(cols),
                "n_complexity_units": _count_complexity_units(final_model),
                "n_candidates_tuned": tune_res["n_candidates"],
                "cv_rmse": tune_res["cv_rmse"],
                "cv_mae": tune_res["cv_mae"],
                "train_rmse": round(train_rmse, 4),
                "test_mae_2023_2025": float(metrics.loc["2023-2025", "mae"]),
                "test_rmse_2023_2025": float(metrics.loc["2023-2025", "rmse"]),
                "test_mape_2023_2025": float(metrics.loc["2023-2025", "mape"]),
                "test_mae_2023": float(metrics.loc["2023", "mae"]),
                "test_mae_2024_2025": float(metrics.loc["2024-2025", "mae"]),
                "best_params": repr(tune_res["best_params"]),
            }
        )

    return pd.DataFrame(rows).sort_values(
        ["test_mae_2023_2025", "cv_rmse"], ascending=[True, True], na_position="last"
    ).reset_index(drop=True)


def run_challenger_pipeline(
    mart_df: pd.DataFrame,
    selected_models: tuple[str, ...] | list[str] | None = None,
    param_grids: dict[str, dict] | None = None,
    feature_cols: list[str] | None = None,
    n_splits: int = 5,
    n_perm_repeats: int = 30,
    random_state: int = RANDOM_STATE,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, dict]:
    """Huấn luyện, dự báo và trích xuất thông số cho các mô hình thách thức đã chọn."""
    train_df, test_df = _split_and_verify_mart(mart_df)
    cols = list(COMPETITOR_FEATURES if feature_cols is None else feature_cols)
    chosen = tuple(DEFAULT_SELECTED_MODELS if selected_models is None else selected_models)

    X_train = train_df[cols]
    y_train_delta = train_df["target_delta"]
    X_test = test_df[cols]
    y_test_delta = test_df["target_delta"]

    pred_frames = []
    fi_frames = []
    tuning_summary = {}

    for model_name in chosen:
        if model_name == "sarimax_exog":
            exog_res = fit_and_rollout_sarimax_exog(train_df, test_df)
            pred_frame = build_prediction_frame(
                month_key=test_df["month_key"],
                model_name=model_name,
                actual_usd_t=test_df["y"],
                predicted_usd_t=exog_res["predictions"],
            )
            pred_frames.append(pred_frame)
            fi_frames.append(_extract_sarimax_exog_importance(exog_res))
            tuning_summary[model_name] = {
                "family": CANDIDATE_SPECS[model_name]["family"],
                "complexity_tier": CANDIDATE_SPECS[model_name]["complexity_tier"],
                "n_complexity_units": exog_res["n_complexity_units"],
                "n_train_rows": len(train_df),
                "n_test_rows": len(test_df),
                "n_features": len(exog_res["exog_cols"]),
                "features": exog_res["exog_cols"],
                "best_order": exog_res["best_order"],
                "aic": exog_res["aic"],
                "bic": exog_res["bic"],
                "n_candidates": exog_res["n_candidates"],
                "max_param_drift": exog_res["max_param_drift"],
                "train_in_sample_rmse": exog_res["train_in_sample_rmse"],
                "exog_coefs": exog_res["exog_coefs"],
            }
            continue

        grid = None if param_grids is None else param_grids.get(model_name)
        tune_res = tune_challenger_timeseries(
            model_name=model_name,
            X_train=X_train,
            y_train_delta=y_train_delta,
            param_grid=grid,
            n_splits=n_splits,
            random_state=random_state,
        )

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            final_model = make_challenger_estimator(
                model_name, tune_res["best_params"], random_state=random_state
            )
            final_model.fit(X_train, y_train_delta)

        y_hat_delta_test = final_model.predict(X_test)
        y_hat_price_test = test_df["y_lag_1"].to_numpy(dtype=float) + y_hat_delta_test

        y_hat_delta_train = final_model.predict(X_train)
        train_rmse = float(
            np.sqrt(np.mean((y_train_delta.to_numpy(dtype=float) - y_hat_delta_train) ** 2))
        )

        pred_frame = build_prediction_frame(
            month_key=test_df["month_key"],
            model_name=model_name,
            actual_usd_t=test_df["y"],
            predicted_usd_t=y_hat_price_test,
        )
        pred_frames.append(pred_frame)

        fi_frame = extract_challenger_importance(
            model=final_model,
            model_name=model_name,
            feature_cols=cols,
            X_train=X_train,
            y_train_delta=y_train_delta,
            X_test=X_test,
            y_test_delta=y_test_delta,
            n_repeats=n_perm_repeats,
            random_state=random_state,
        )
        fi_frames.append(fi_frame)

        tuning_summary[model_name] = {
            "family": CANDIDATE_SPECS[model_name]["family"],
            "complexity_tier": CANDIDATE_SPECS[model_name]["complexity_tier"],
            "n_complexity_units": _count_complexity_units(final_model),
            "n_train_rows": len(train_df),
            "n_test_rows": len(test_df),
            "n_features": len(cols),
            "features": cols,
            "train_in_sample_rmse": round(train_rmse, 4),
            **tune_res,
        }

    pred_df = pd.concat(pred_frames, ignore_index=True)
    fi_df = pd.concat(fi_frames, ignore_index=True)
    validate_predictions(pred_df, mart_df, expected_models=chosen)
    metrics_df = evaluate_predictions(pred_df)
    return pred_df, metrics_df, fi_df, tuning_summary
