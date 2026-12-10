"""Import public job modules through package names and verify --help across all 3 clusters."""
import importlib
import subprocess
import sys

import pytest


@pytest.mark.parametrize("name", ["run_all_silver"])
def test_module_import_has_no_execution_side_effect(name):
    assert callable(importlib.import_module("jobs.silver." + name).main)


@pytest.mark.parametrize(
    "module",
    [
        "jobs.bronze.validate_nso_bronze",
        "jobs.silver.run_all_silver",
        "jobs.gold.run_gold",
        "jobs.gold.query_gold",
        "jobs.analytics.build_powerbi_marts",
        "jobs.analytics.export_powerbi",
        "jobs.forecasting.extract_gold_prices",
        "jobs.forecasting.build_forecasting_mart",
        "jobs.forecasting.run_naive_baseline",
        "jobs.forecasting.run_sarima",
        "jobs.forecasting.run_xgboost_models",
        "jobs.forecasting.run_challenger_models",
        "jobs.forecasting.summarize_forecasts",
        "jobs.forecasting.validate_model_predictions",
        "jobs.forecasting.audit_dq19_cross_check",
        "jobs.forecasting.run_pipeline",
    ],
)
def test_cli_help_without_spark_session_or_catalog(module):
    result = subprocess.run([sys.executable, "-m", module, "--help"], capture_output=True, text=True, timeout=15)
    assert result.returncode == 0 and "usage:" in result.stdout
