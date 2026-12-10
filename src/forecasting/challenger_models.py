"""Hai mô hình đối chứng bổ sung: SARIMAX-Exog (ngoại sinh) và Huber Linear."""
from __future__ import annotations

import itertools
import warnings
import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.linear_model import HuberRegressor
from sklearn.model_selection import TimeSeriesSplit
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from statsmodels.tsa.statespace.sarimax import SARIMAX

from forecasting.metrics import build_prediction_frame, evaluate_predictions, validate_predictions
from forecasting.xgboost_model import COMPETITOR_FEATURES, RANDOM_STATE, split_and_verify_mart

SARIMAX_EXOG_FEATURES = ["thai5_lag_1", "pak5_lag_1", "india_parb_lag_1"]
SARIMAX_EXOG_ORDERS = ((1, 1, 0), (0, 1, 1), (1, 1, 1), (2, 1, 0), (2, 1, 1))
DEFAULT_SELECTED_MODELS = ("sarimax_exog", "huber")

CANDIDATE_SPECS = {
    "sarimax_exog": {"family": "time_series_exog", "complexity_tier": "very_low", "orders": SARIMAX_EXOG_ORDERS},
    "huber": {
        "family": "linear_robust",
        "complexity_tier": "very_low",
        "param_grid": {
            "model__alpha": [0.1, 1.0, 10.0, 50.0, 100.0],
            "model__epsilon": [1.1, 1.35, 1.75],
        },
    },
}


def make_challenger_estimator(model_name: str, params: dict | None = None, random_state: int = RANDOM_STATE):
    """Khởi tạo pipeline HuberRegressor (SimpleImputer + StandardScaler + Huber)."""
    if model_name != "huber":
        raise ValueError(f"Unknown tabular challenger model: {model_name}")
    est = Pipeline([
        ("imputer", SimpleImputer(strategy="median")),
        ("scaler", StandardScaler()),
        ("model", HuberRegressor(max_iter=2000)),
    ])
    if params:
        est.set_params(**params)
    return est


def tune_challenger_timeseries(
    model_name: str,
    X_train: pd.DataFrame,
    y_train_delta: pd.Series,
    param_grid: dict | None = None,
    n_splits: int = 5,
    random_state: int = RANDOM_STATE,
) -> dict:
    """Chọn siêu tham số bằng TimeSeriesSplit khép kín trên tập train."""
    if model_name not in CANDIDATE_SPECS or model_name == "sarimax_exog":
        raise ValueError(f"Unknown tabular challenger model: {model_name}")
    grid = CANDIDATE_SPECS[model_name]["param_grid"] if param_grid is None else param_grid
    keys = list(grid.keys())
    splits = list(TimeSeriesSplit(n_splits=n_splits).split(X_train))

    best_params, best_cv_rmse, best_cv_mae, n_candidates = None, float("inf"), float("inf"), 0
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        for values in itertools.product(*(grid[k] for k in keys)):
            params = dict(zip(keys, values))
            n_candidates += 1
            rmses, maes = [], []
            for tr_idx, va_idx in splits:
                est = make_challenger_estimator(model_name, params, random_state=random_state)
                est.fit(X_train.iloc[tr_idx], y_train_delta.iloc[tr_idx])
                err = y_train_delta.iloc[va_idx].to_numpy(dtype=float) - est.predict(X_train.iloc[va_idx])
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


def fit_and_rollout_sarimax_exog(
    train_df: pd.DataFrame,
    test_df: pd.DataFrame,
    exog_cols: list[str] | tuple[str, ...] = SARIMAX_EXOG_FEATURES,
    orders: tuple[tuple[int, int, int], ...] = SARIMAX_EXOG_ORDERS,
    order: tuple[int, int, int] | None = None,
    maxiter: int = 200,
) -> dict:
    """Fit SARIMAX trên log(y) với biến ngoại sinh trên train và cuộn 1 bước (refit=False)."""
    cols = list(exog_cols)
    imp = SimpleImputer(strategy="median").fit(train_df[cols])
    sc = StandardScaler().fit(imp.transform(train_df[cols]))
    ex_train = sc.transform(imp.transform(train_df[cols]))
    ex_test = sc.transform(imp.transform(test_df[cols]))

    y_train_log = np.log(train_df["y"].to_numpy(dtype=float))
    y_test_log = np.log(test_df["y"].to_numpy(dtype=float))

    best_res, best_order, best_aic = None, None, float("inf")
    candidate_orders = (tuple(order),) if order is not None else orders
    for cand in candidate_orders:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            try:
                res = SARIMAX(
                    y_train_log, exog=ex_train, order=tuple(cand),
                    enforce_stationarity=False, enforce_invertibility=False,
                ).fit(disp=False, maxiter=maxiter)
                if res.mle_retvals.get("converged", True) and not caught and float(res.aic) < best_aic:
                    best_aic, best_order, best_res = float(res.aic), tuple(cand), res
            except Exception:
                continue

    if best_res is None:
        raise RuntimeError("No converged SARIMAX-Exog model found on train set")

    burn_in = max(1, int(getattr(best_res, "loglikelihood_burn", 0)), best_order[0] + best_order[1])
    fitted_train = np.exp(np.asarray(best_res.fittedvalues, dtype=float))
    train_rmse = float(np.sqrt(np.mean((train_df["y"].to_numpy(dtype=float)[burn_in:] - fitted_train[burn_in:]) ** 2)))

    frozen_params = np.asarray(best_res.params, dtype=float).copy()
    cur_res, preds, max_drift = best_res, [], 0.0
    for i in range(len(test_df)):
        ex_row = ex_test[i : i + 1]
        preds.append(float(np.exp(float(cur_res.get_forecast(steps=1, exog=ex_row).predicted_mean[0]))))
        if i < len(test_df) - 1:
            cur_res = cur_res.append([y_test_log[i]], exog=ex_row, refit=False)
            max_drift = max(max_drift, float(np.max(np.abs(np.asarray(cur_res.params, dtype=float) - frozen_params))))

    return {
        "predictions": np.asarray(preds, dtype=float),
        "best_order": list(best_order),
        "aic": round(float(best_res.aic), 4),
        "bic": round(float(best_res.bic), 4),
        "n_candidates": len(candidate_orders),
        "n_complexity_units": int(len(best_res.params) - 1),
        "max_param_drift": max_drift,
        "train_in_sample_rmse": round(train_rmse, 4),
        "exog_cols": cols,
        "exog_coefs": {col: float(best_res.params[idx]) for idx, col in enumerate(cols)},
        "param_names": list(best_res.param_names),
        "params": [round(float(v), 6) for v in best_res.params],
    }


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
    """Trích xuất độ quan trọng đặc trưng (hệ số |coef_| và Permutation Importance)."""
    core = model.named_steps["model"] if isinstance(model, Pipeline) else model
    native = np.abs(np.asarray(core.coef_, dtype=float).ravel()) if hasattr(core, "coef_") else np.zeros(len(feature_cols))
    total = float(native.sum())
    shares = (native / total * 100.0) if total > 0 else np.zeros_like(native)

    kw = dict(scoring="neg_root_mean_squared_error", n_repeats=n_repeats, random_state=random_state, n_jobs=1)
    perm_train = permutation_importance(model, X_train, y_train_delta, **kw)
    perm_test = permutation_importance(model, X_test, y_test_delta, **kw)

    rows = [
        {
            "model_name": model_name,
            "feature": col,
            "feature_group": "competitor" if any(t in col.lower() for t in ("thai", "india", "pak", "spread")) else "base",
            "native_signal": round(float(native[i]), 6),
            "native_share_pct": round(float(shares[i]), 4),
            "perm_train_rmse_mean": round(float(perm_train.importances_mean[i]), 6),
            "perm_train_rmse_std": round(float(perm_train.importances_std[i]), 6),
            "perm_test_rmse_mean": round(float(perm_test.importances_mean[i]), 6),
            "perm_test_rmse_std": round(float(perm_test.importances_std[i]), 6),
        }
        for i, col in enumerate(feature_cols)
    ]
    return pd.DataFrame(rows).sort_values(["model_name", "perm_test_rmse_mean", "native_share_pct"], ascending=[True, False, False]).reset_index(drop=True)


def run_challenger_pipeline(
    mart_df: pd.DataFrame,
    selected_models: tuple[str, ...] | list[str] | None = None,
    param_grids: dict[str, dict] | None = None,
    feature_cols: list[str] | None = None,
    n_splits: int = 5,
    n_perm_repeats: int = 30,
    random_state: int = RANDOM_STATE,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, dict]:
    """Huấn luyện, dự báo và đánh giá các mô hình đối chứng (mặc định: sarimax_exog, huber)."""
    train_df, test_df = split_and_verify_mart(mart_df)
    cols = list(COMPETITOR_FEATURES if feature_cols is None else feature_cols)
    chosen = tuple(DEFAULT_SELECTED_MODELS if selected_models is None else selected_models)

    X_train, y_train_delta = train_df[cols], train_df["target_delta"]
    X_test, y_test_delta = test_df[cols], test_df["target_delta"]
    pred_frames, fi_frames, tuning_summary = [], [], {}

    for model_name in chosen:
        if model_name == "sarimax_exog":
            exog = fit_and_rollout_sarimax_exog(train_df, test_df)
            pred_frames.append(build_prediction_frame(test_df["month_key"], model_name, test_df["y"], exog["predictions"]))
            sigs = np.array([abs(float(exog["exog_coefs"][c])) for c in exog["exog_cols"]], dtype=float)
            tot = float(sigs.sum())
            shares = (sigs / tot * 100.0) if tot > 0 else np.zeros_like(sigs)
            fi_frames.append(pd.DataFrame([
                {
                    "model_name": "sarimax_exog", "feature": c, "feature_group": "competitor",
                    "native_signal": round(float(sigs[i]), 6), "native_share_pct": round(float(shares[i]), 4),
                    "perm_train_rmse_mean": 0.0, "perm_train_rmse_std": 0.0,
                    "perm_test_rmse_mean": 0.0, "perm_test_rmse_std": 0.0,
                }
                for i, c in enumerate(exog["exog_cols"])
            ]).sort_values("native_share_pct", ascending=False).reset_index(drop=True))
            tuning_summary[model_name] = {
                "family": CANDIDATE_SPECS[model_name]["family"],
                "complexity_tier": CANDIDATE_SPECS[model_name]["complexity_tier"],
                "n_complexity_units": exog["n_complexity_units"],
                "n_train_rows": len(train_df), "n_test_rows": len(test_df),
                "n_features": len(exog["exog_cols"]), "features": exog["exog_cols"],
                "best_order": exog["best_order"], "aic": exog["aic"], "bic": exog["bic"],
                "n_candidates": exog["n_candidates"], "max_param_drift": exog["max_param_drift"],
                "train_in_sample_rmse": exog["train_in_sample_rmse"], "exog_coefs": exog["exog_coefs"],
            }
            continue

        grid = None if param_grids is None else param_grids.get(model_name)
        tune_res = tune_challenger_timeseries(model_name, X_train, y_train_delta, param_grid=grid, n_splits=n_splits, random_state=random_state)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            final_model = make_challenger_estimator(model_name, tune_res["best_params"], random_state=random_state)
            final_model.fit(X_train, y_train_delta)

        y_hat_price_test = test_df["y_lag_1"].to_numpy(dtype=float) + final_model.predict(X_test)
        train_rmse = float(np.sqrt(np.mean((y_train_delta.to_numpy(dtype=float) - final_model.predict(X_train)) ** 2)))
        core = final_model.named_steps["model"]
        n_units = int(np.sum(np.abs(np.asarray(core.coef_).ravel()) > 1e-8)) + 1

        pred_frames.append(build_prediction_frame(test_df["month_key"], model_name, test_df["y"], y_hat_price_test))
        fi_frames.append(
            extract_challenger_importance(final_model, model_name, cols, X_train, y_train_delta, X_test, y_test_delta, n_perm_repeats, random_state)
        )
        tuning_summary[model_name] = {
            "family": CANDIDATE_SPECS[model_name]["family"],
            "complexity_tier": CANDIDATE_SPECS[model_name]["complexity_tier"],
            "n_complexity_units": n_units,
            "n_train_rows": len(train_df), "n_test_rows": len(test_df),
            "n_features": len(cols), "features": cols,
            "train_in_sample_rmse": round(train_rmse, 4),
            **tune_res,
        }

    pred_df = pd.concat(pred_frames, ignore_index=True)
    fi_df = pd.concat(fi_frames, ignore_index=True)
    validate_predictions(pred_df, mart_df, expected_models=chosen)
    return pred_df, evaluate_predictions(pred_df), fi_df, tuning_summary
