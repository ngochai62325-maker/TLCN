"""Kiểm thử thứ tự tuần tự và liên kết E2E của 3 DAG (Bronze, Silver, End-to-End)."""

from airflow.models import DagBag
from silver.framework import BRONZE_SOURCES, DATASETS, PROFILE


def test_local_nine_dags_sequential_and_e2e_chain():
    bag = DagBag(dag_folder="dags/", include_examples=False)
    assert not bag.import_errors

    bronze = bag.dags["rice_lakehouse_ingestion"]
    silver = bag.dags["rice_lakehouse_silver_pipeline"]
    assert silver.params["local_profile"] == PROFILE
    assert silver.params["silver_namespace"] == "silver_local"

    for dag, ids in ((bronze, [f"ingest_{s}" for s in BRONZE_SOURCES]), (silver, [f"transform_{d}" for d in DATASETS])):
        for prev, nxt in zip(ids, ids[1:]):
            assert prev in dag.get_task(nxt).upstream_task_ids

    e2e = bag.dags["rice_lakehouse_end_to_end_pipeline"]
    chain = ["run_bronze_ingestion", "run_silver_pipeline", "run_gold_pipeline", "export_marts"]
    for prev, nxt in zip(chain, chain[1:]):
        assert nxt in e2e.get_task(prev).downstream_task_ids
