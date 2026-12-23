"""DAG điều phối toàn trình: Bronze (Ingestion) -> Silver -> Gold -> Export Marts."""
from __future__ import annotations

from datetime import timedelta
import json
from pathlib import Path
import sys

try:
    import pendulum
    from airflow import DAG
    from airflow.decorators import task
    from airflow.operators.trigger_dagrun import TriggerDagRunOperator
except ImportError:  # Cho phép import kiểm tra trên Windows host không cài Airflow.
    class _Stub:
        def __init__(self, *a, **kw):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            pass

        def __rshift__(self, other):
            return other

        def __rrshift__(self, other):
            return self

    class _TaskStub(_Stub):
        def __call__(self, *a, **kw):
            return _Stub()

    DAG = TriggerDagRunOperator = _Stub
    task = lambda **kw: (lambda fn: _TaskStub())
    pendulum = type("pendulum", (), {"datetime": staticmethod(lambda *a, **kw: None)})()

ROOT = Path(__file__).resolve().parents[1]
for p in (ROOT, ROOT / "src"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))


def run_export_marts(conf: dict | None = None, root: Path = ROOT) -> dict:
    """Đồng bộ `iceberg.bi_serving` cho Streamlit, cập nhật forecasting_mart.csv + kiểm định DQ19 sau khi Gold xong (tùy chọn xuất CSV cũ)."""
    import pandas as pd

    conf = conf or {}
    summary: dict = {"status": "SUCCESS", "powerbi": None, "forecast_mart": None}

    if conf.get("export_powerbi", False):
        from analytics.powerbi import export_bundle, verify_bundle

        folder, manifest = export_bundle(Path(root) / "exports" / "powerbi")
        verified = False
        if conf.get("verify_powerbi", True) and (Path(folder) / "export_manifest.json").is_file():
            verify_bundle(folder, verify_sql_provenance=False)
            verified = True
        summary["powerbi"] = {
            "status": "DATA_MARTS_EXPORTED",
            "bundle": str(folder),
            "published_batch": manifest["published_batch"],
            "verified": verified,
            "rows": {name: info["rows"] for name, info in manifest["outputs"].items()},
        }

    if conf.get("export_forecast_mart", True):
        from analytics.client import trino_endpoint
        from forecasting.mart import build_mart, check_dq19
        from jobs.forecasting import extract_gold_prices

        forecast_dir = Path(root) / "exports" / "forecast"
        prov = extract_gold_prices.extract_all(out_dir=forecast_dir, trino_url=trino_endpoint())
        raw = pd.read_csv(forecast_dir / "gold_prices_monthly.csv")
        mart = build_mart(raw)
        mart.to_csv(forecast_dir / "forecasting_mart.csv", index=False)
        dq19 = check_dq19(raw, mart)
        (forecast_dir / "dq19_mart_report.json").write_text(json.dumps(dq19, indent=2), encoding="utf-8")
        summary["forecast_mart"] = {"provenance": prov, "dq19": dq19}

    if conf.get("sync_bi_serving", True):
        from analytics.bi_serving import sync_views
        from analytics.client import trino_endpoint

        summary["bi_serving_views"] = sync_views(trino_url=trino_endpoint())

    return summary


def run_forecasting_models(conf: dict | None = None, root: Path = ROOT) -> dict:
    """Chạy pipeline dự báo giá gạo từ forecasting_mart.csv nếu môi trường có đủ thư viện ML."""
    conf = conf or {}
    if not conf.get("run_forecasting", True):
        return {"status": "SKIPPED_BY_CONF"}

    forecast_dir = Path(root) / "exports" / "forecast"
    mart_csv = forecast_dir / "forecasting_mart.csv"
    raw_csv = forecast_dir / "gold_prices_monthly.csv"
    if not mart_csv.is_file():
        return {"status": "SKIPPED_NO_MART", "mart_csv": str(mart_csv)}

    try:
        import matplotlib  # noqa: F401
        import sklearn  # noqa: F401
        import statsmodels  # noqa: F401
        import xgboost  # noqa: F401
    except ImportError as exc:
        return {"status": "SKIPPED_MISSING_ML_LIBS", "detail": str(exc)}

    from jobs.forecasting.run_pipeline import run_pipeline

    pred_df, metrics_df = run_pipeline(
        start_from="mart",
        raw_csv=raw_csv,
        mart_csv=mart_csv,
        out_dir=forecast_dir,
        with_multi_horizon=conf.get("with_multi_horizon", True),
    )
    result = {
        "status": "SUCCESS",
        "predictions_rows": len(pred_df),
        "metrics_rows": len(metrics_df),
        "out_dir": str(forecast_dir),
    }
    if conf.get("sync_bi_serving", True):
        try:
            from analytics.bi_serving import sync_forecast_tables
            from analytics.client import trino_endpoint

            result["bi_serving_tables"] = sync_forecast_tables(
                forecast_dir=forecast_dir, trino_url=trino_endpoint()
            )
        except Exception as exc:  # Trino có thể chưa bật khi chạy unit/offline.
            result["bi_serving_sync_warning"] = str(exc)
    return result


with DAG(
    dag_id="rice_lakehouse_end_to_end_pipeline",
    default_args={"owner": "data_engineering", "depends_on_past": False, "retries": 0},
    description="End-to-end orchestrator: Bronze (Ingestion) -> Silver -> Gold -> Export Marts",
    schedule=None,
    start_date=pendulum.datetime(2026, 10, 26, tz="Asia/Bangkok"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    render_template_as_native_obj=True,
    tags=["rice-lakehouse", "end-to-end", "orchestrator"],
) as dag:
    _trigger_kw = dict(
        wait_for_completion=True, poke_interval=15, allowed_states=["success"], failed_states=["failed"],
        reset_dag_run=False, deferrable=False, retries=0, execution_timeout=timedelta(hours=2),
    )
    run_bronze_ingestion = TriggerDagRunOperator(
        task_id="run_bronze_ingestion", trigger_dag_id="rice_lakehouse_ingestion",
        conf="{{ dag_run.conf.get('bronze_conf', {}) }}", **_trigger_kw,
    )
    run_silver_pipeline = TriggerDagRunOperator(
        task_id="run_silver_pipeline", trigger_dag_id="rice_lakehouse_silver_pipeline",
        conf="{{ dag_run.conf.get('silver_conf', {}) }}", **_trigger_kw,
    )
    run_gold_pipeline = TriggerDagRunOperator(
        task_id="run_gold_pipeline", trigger_dag_id="rice_lakehouse_gold_pipeline",
        conf="{{ dag_run.conf.get('gold_conf', {}) }}", **_trigger_kw,
    )

    @task(task_id="export_marts", retries=0)
    def export_marts_task(**context):
        dag_run = context.get("dag_run")
        return run_export_marts(conf=(dag_run.conf or {}) if dag_run else {})

    @task(task_id="run_forecasting", retries=0)
    def run_forecasting_task(**context):
        dag_run = context.get("dag_run")
        return run_forecasting_models(conf=(dag_run.conf or {}) if dag_run else {})

    export_marts = export_marts_task()
    run_forecasting = run_forecasting_task()
    run_bronze_ingestion >> run_silver_pipeline >> run_gold_pipeline >> export_marts >> run_forecasting
