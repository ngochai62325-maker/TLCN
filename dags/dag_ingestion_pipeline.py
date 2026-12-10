"""Airflow DAG tầng Bronze: Khởi tạo PostgreSQL/MinIO -> Nạp tuần tự 9 nguồn -> Xác nhận batch."""

from __future__ import annotations

import logging
import os
import sys
from typing import Any, Dict

import pendulum
from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator

for p in ["/opt/airflow/src", os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))]:
    if p not in sys.path and os.path.exists(p):
        sys.path.insert(0, p)

from ingestion.orchestration.pipeline_tasks import run_ingestion_task, verify_local_bronze_batch
from ingestion.storage.bronze_writer import BronzeIcebergWriter
from ingestion.storage.metadata_repository import MetadataRepository
from silver.framework import BRONZE_SOURCES

with DAG(
    dag_id="rice_lakehouse_ingestion",
    default_args={"owner": "data_engineering", "depends_on_past": False, "retries": 0},
    description="Bronze ingestion pipeline for 9 rice market sources",
    schedule=None,
    start_date=pendulum.datetime(2026, 9, 26, tz="Asia/Bangkok"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["ingestion", "bronze", "lakehouse"],
) as dag:

    @task(task_id="initialize_metadata")
    def initialize_metadata_task():
        MetadataRepository().initialize()
        try:
            BronzeIcebergWriter().ensure_schema()
        except Exception as exc:
            logging.warning("Could not pre-initialize Iceberg bronze schema: %s", exc)
        return True

    @task(task_id="run_ingestion", retries=0, multiple_outputs=True)
    def build_run_ingestion_task(source_id: str, **context) -> Dict[str, Any]:
        conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
        return run_ingestion_task(source_id, force_reprocess=bool(conf.get("force_reprocess", False)))

    @task(task_id="verify_bronze_batch")
    def batch_gate(results, **context):
        verified = verify_local_bronze_batch(results)
        verified["bronze_dag_run_id"] = context["run_id"]
        return verified

    init_task = initialize_metadata_task()
    start_all = EmptyOperator(task_id="start_lakehouse_ingestion")
    end_all = EmptyOperator(task_id="end_lakehouse_ingestion")

    init_task >> start_all
    ingestions = [build_run_ingestion_task.override(task_id=f"ingest_{src}")(src) for src in BRONZE_SOURCES]
    for src_task in ingestions:
        start_all >> src_task
    for prev, nxt in zip(ingestions, ingestions[1:]):
        prev >> nxt

    batch_gate(ingestions) >> end_all
