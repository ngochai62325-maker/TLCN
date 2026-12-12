"""Mô hình đối chứng bổ sung: SARIMAX-Exog (ngoại sinh)."""
from __future__ import annotations

import warnings
import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.preprocessing import StandardScaler
from statsmodels.tsa.statespace.sarimax import SARIMAX

from forecasting.metrics import build_prediction_frame, evaluate_predictions, validate_predictions
from forecasting.xgboost_model import split_and_verify_mart

SARIMAX_EXOG_FEATURES = ["thai5_lag_1", "pak5_lag_1", "india_parb_lag_1"]
SARIMAX_EXOG_ORDERS = ((1, 1, 0), (0, 1, 1), (1, 1, 1), (2, 1, 0), (2, 1, 1))
DEFAULT_SELECTED_MODELS = ("sarimax_exog",)

CANDIDATE_SPECS = {
    "sarimax_exog": {"family": "time_series_exog", "complexity_tier": "very_low", "orders": SARIMAX_EXOG_ORDERS},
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


def run_challenger_pipeline(
    mart_df: pd.DataFrame,
    selected_models: tuple[str, ...] | list[str] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, dict]:
    """Huấn luyện, dự báo và đánh giá mô hình đối chứng (mặc định: sarimax_exog)."""
    train_df, test_df = split_and_verify_mart(mart_df)
    chosen = tuple(DEFAULT_SELECTED_MODELS if selected_models is None else selected_models)

    pred_frames, fi_frames, tuning_summary = [], [], {}

    for model_name in chosen:
        if model_name != "sarimax_exog":
            raise ValueError(f"Unknown challenger model: {model_name}")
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

    pred_df = pd.concat(pred_frames, ignore_index=True)
    fi_df = pd.concat(fi_frames, ignore_index=True)
    validate_predictions(pred_df, mart_df, expected_models=chosen)
    return pred_df, evaluate_predictions(pred_df), fi_df, tuning_summary
