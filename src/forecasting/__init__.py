"""Thư viện dự báo giá gạo hàng tháng (Mart, Metrics, Naive, SARIMA, XGBoost, Challenger, Audit)."""
from importlib import import_module

_EXPORTS = {
    "run_dq19_cross_audit": "forecasting.audit",
    "run_challenger_pipeline": "forecasting.challenger_models",
    "MART_COLUMNS": "forecasting.mart",
    "build_mart": "forecasting.mart",
    "check_dq19": "forecasting.mart",
    "load_series_from_mart": "forecasting.mart",
    "compute_error_metrics": "forecasting.metrics",
    "evaluate_predictions": "forecasting.metrics",
    "validate_model_predictions": "forecasting.metrics",
    "predict_naive": "forecasting.naive",
    "run_sarima_pipeline": "forecasting.sarima",
    "ALL_MODELS": "forecasting.summary",
    "run_xgboost_pipeline": "forecasting.xgboost_model",
}

__all__ = [
    "MART_COLUMNS", "ALL_MODELS",
    "build_mart", "check_dq19", "load_series_from_mart",
    "compute_error_metrics", "evaluate_predictions", "validate_model_predictions",
    "predict_naive", "run_sarima_pipeline", "run_xgboost_pipeline",
    "run_challenger_pipeline", "run_dq19_cross_audit",
]


def __getattr__(name: str):
    module_name = _EXPORTS.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(module_name), name)
    globals()[name] = value
    return value
