"""Airflow DAG tầng Silver: Kiểm tra Bronze -> Transform tuần tự 9 dataset -> Audit DQ -> Phát tín hiệu cho Gold."""

from pathlib import Path
import sys

import pendulum
from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from ingestion.orchestration.pipeline_tasks import resolve_local_bronze_batch
from silver.framework import DATASETS, NAMESPACE, PROFILE, mapping, trigger_spark_job

with DAG(
    dag_id="rice_lakehouse_silver_pipeline",
    default_args={"owner": "data_engineering", "retries": 0},
    description="Silver cleaning, quarantine, MERGE and quality audit",
    schedule=None,
    start_date=pendulum.datetime(2026, 10, 1, tz="Asia/Bangkok"),
    params={"local_profile": PROFILE, "silver_namespace": NAMESPACE, "silver_release": None},
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["silver", "spark", "iceberg"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    @task(task_id="gate_check_bronze")
    def check_bronze_readiness(**context):
        conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
        batch = resolve_local_bronze_batch(conf)
        checks = [trigger_spark_job(dataset=d, action="check-bronze", profile=PROFILE) for d in DATASETS]
        return {"checks": checks, "bronze_inputs": batch["bronze_inputs"]}

    @task(retries=0)
    def transform_dataset(dataset_id: str, **context):
        conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
        bronze_inputs = (conf.get("bronze_batch") or {}).get("bronze_inputs")
        if not bronze_inputs and context.get("ti") is not None:
            gate_out = context["ti"].xcom_pull(task_ids="gate_check_bronze")
            if isinstance(gate_out, dict):
                bronze_inputs = gate_out.get("bronze_inputs")
        if not bronze_inputs:
            bronze_inputs = resolve_local_bronze_batch(conf)["bronze_inputs"]

        proof = bronze_inputs[mapping(dataset_id)[0]]
        return trigger_spark_job(
            dataset=dataset_id,
            mode=conf.get("mode", "full"),
            run_id=proof.get("proved_run_id") if conf.get("mode") == "incremental" else None,
            pipeline_run_id=context["run_id"],
            profile=PROFILE,
            bronze_snapshot_id=proof["snapshot_id"],
        )

    @task(task_id="silver_data_quality_audit")
    def silver_dq_audit(results):
        for result in results:
            for metrics in result.values():
                if metrics["prepared_count"] != metrics["valid_count"] + metrics["quarantine_count"]:
                    raise ValueError("Silver reconciliation failed")
                if metrics["valid_count"] != metrics["dedup_count"] + metrics["duplicate_count"]:
                    raise ValueError("Silver dedup reconciliation failed")
        return [trigger_spark_job(dataset=d, action="audit", profile=PROFILE) for d in DATASETS]

    @task(task_id="publish_silver_signal")
    def publish_signal(audit):
        if any(a["status"] != "PASSED" for a in audit):
            raise ValueError("Silver audit did not pass")
        return {"silver_status": "DQ_PASSED", "profile": PROFILE, "datasets": list(DATASETS)}

    gate = check_bronze_readiness()
    transformations = [transform_dataset.override(task_id=f"transform_{d}")(d) for d in DATASETS]
    for prev, nxt in zip(transformations, transformations[1:]):
        prev >> nxt

    audit = silver_dq_audit(transformations)
    signal = publish_signal(audit)
    start >> gate >> transformations
    signal >> end
