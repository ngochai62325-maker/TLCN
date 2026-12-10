"""Các hàm tác vụ Airflow cho luồng Bronze và bàn giao snapshot sang Silver."""

from __future__ import annotations

from typing import Any, Dict

from ingestion.core.enums import IngestionStatus
from ingestion.core.ingestion_engine import IngestionEngine
from ingestion.storage.bronze_writer import BronzeIcebergWriter
from ingestion.storage.metadata_repository import MetadataRepository

try:
    from airflow.exceptions import AirflowException
except ImportError:
    class AirflowException(Exception):
        pass


def run_ingestion_task(source_id: str, force_reprocess: bool = False, profile: str | None = None, **kwargs: Any) -> Dict[str, Any]:
    """Chạy nạp 1 nguồn vào Iceberg Bronze và trả về thông tin snapshot để Silver đọc đúng phiên bản."""
    engine = IngestionEngine.create_default()
    result = engine.run_with_readiness_check(source_id, force_reprocess=force_reprocess)

    if result.status in (IngestionStatus.FAILED, IngestionStatus.NOT_READY):
        raise AirflowException(f"Bronze ingestion failed for '{source_id}': {result.error_message}")

    record = result.to_dict()
    proof = local_bronze_proof(record, engine.metadata_repo, engine.bronze_writer)
    return {**record, "bronze_identity": proof}


def local_bronze_proof(record: Dict[str, Any], repository: MetadataRepository, writer: BronzeIcebergWriter | None = None) -> Dict[str, Any]:
    """Đọc lại metadata snapshot thực tế của bảng `iceberg.bronze.<source_id>` để truyền sang Silver."""
    source = record["source_id"]
    proved_run = record["run_id"]
    if record.get("status") == "SKIPPED":
        snap = repository.find_snapshot_by_checksum(source, record["checksum"])
        if not snap:
            raise AirflowException(f"Missing previous snapshot record for skipped source '{source}'")
        proved_run = snap["run_id"]

    prior = repository.get_run(proved_run)
    if not prior or prior.get("status") != "SUCCESS":
        raise AirflowException(f"Missing successful Bronze run '{proved_run}' for '{source}'")

    writer = writer or BronzeIcebergWriter()
    catalog = writer.get_iceberg_catalog()
    table = catalog.load_table(f"bronze.{source}")
    snapshot = table.current_snapshot()
    if snapshot is None:
        raise AirflowException(f"No committed Iceberg snapshot for bronze.{source}")

    return {
        "table": f"iceberg.bronze.{source}",
        "uuid": str(table.metadata.table_uuid),
        "snapshot_id": str(snapshot.snapshot_id),
        "schema_id": table.metadata.current_schema_id,
        "metadata_location": table.metadata_location,
        "rows": prior["records_extracted"],
        "proved_run_id": proved_run,
        "checksum": record.get("checksum"),
    }


def verify_local_bronze_batch(results) -> Dict[str, Any]:
    """Kiểm tra đủ 9 nguồn Bronze đã chạy xong trước khi kết thúc DAG Bronze."""
    from silver.framework import BRONZE_SOURCES, PROFILE

    if len(results) != len(BRONZE_SOURCES) or {r.get("source_id") for r in results} != set(BRONZE_SOURCES):
        raise AirflowException("Bronze batch must contain all 9 sources.")
    return {
        "status": "PASSED",
        "profile": PROFILE,
        "results": results,
        "bronze_inputs": {r["source_id"]: r["bronze_identity"] for r in results},
    }


def resolve_local_bronze_batch(conf: Dict[str, Any] | None = None) -> Dict[str, Any]:
    """Lấy danh sách snapshot Bronze từ conf truyền vào hoặc trực tiếp từ PyIceberg catalog."""
    from silver.framework import BRONZE_SOURCES, PROFILE

    conf = conf or {}
    batch = conf.get("bronze_batch")
    if isinstance(batch, dict):
        if batch.get("results"):
            return verify_local_bronze_batch(batch["results"])
        if isinstance(batch.get("bronze_inputs"), dict) and set(batch["bronze_inputs"]) == set(BRONZE_SOURCES):
            return {"status": "PASSED", "profile": PROFILE, "bronze_inputs": batch["bronze_inputs"]}

    catalog = BronzeIcebergWriter().get_iceberg_catalog()
    repo = MetadataRepository()
    bronze_inputs = {}
    for source in BRONZE_SOURCES:
        table = catalog.load_table(f"bronze.{source}")
        snapshot = table.current_snapshot()
        if snapshot is None:
            raise AirflowException(f"Missing Bronze snapshot for '{source}'. Run Bronze DAG first.")
        latest_snap = repo.get_latest_snapshot(source)
        bronze_inputs[source] = {
            "table": f"iceberg.bronze.{source}",
            "uuid": str(table.metadata.table_uuid),
            "snapshot_id": str(snapshot.snapshot_id),
            "schema_id": table.metadata.current_schema_id,
            "metadata_location": table.metadata_location,
            "proved_run_id": latest_snap.get("run_id") if latest_snap else None,
            "checksum": latest_snap.get("checksum") if latest_snap else None,
        }
    return {"status": "PASSED", "profile": PROFILE, "bronze_inputs": bronze_inputs}
