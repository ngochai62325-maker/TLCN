"""Kiểm thử cấu trúc 2 DAG Bronze và Silver trong môi trường Airflow runtime."""

from airflow.models import DagBag
from silver.framework import BRONZE_SOURCES, DATASETS


def test_bronze_and_silver_dag_structure():
    bag = DagBag(dag_folder="dags/", include_examples=False)
    assert not bag.import_errors, f"DAG import errors: {bag.import_errors}"

    bronze = bag.dags["rice_lakehouse_ingestion"]
    assert bronze.schedule_interval is None
    assert {t.task_id.removeprefix("ingest_") for t in bronze.tasks if t.task_id.startswith("ingest_")} == set(BRONZE_SOURCES)
    assert "verify_bronze_batch" in bronze.task_ids

    silver = bag.dags["rice_lakehouse_silver_pipeline"]
    assert silver.schedule_interval is None
    assert {t.task_id.removeprefix("transform_") for t in silver.tasks if t.task_id.startswith("transform_")} == set(DATASETS)
    assert len(silver.get_task("silver_data_quality_audit").upstream_task_ids) == 9
