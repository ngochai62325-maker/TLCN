"""Bộ nạp toàn bộ (FullLoader) viết tuần tự 5 bước: Checksum -> Validate -> Idempotent -> Write Chunk -> Save Snapshot."""

from __future__ import annotations

import os
import tempfile
from datetime import datetime, timezone
from typing import Any, Optional

from ingestion.adapters.base_adapter import BaseSourceAdapter
from ingestion.core.config import SourceConfig
from ingestion.core.enums import ChunkStatus, IngestionStatus, LoadStrategy
from ingestion.core.result import IngestionResult
from ingestion.reliability.bronze_quality_validator import BronzeQualityValidator
from ingestion.reliability.quarantine_manager import QuarantineManager
from ingestion.storage.bronze_writer import BronzeIcebergWriter
from ingestion.storage.metadata_repository import MetadataRepository
from ingestion.utils.error_classifier import classify_error
from ingestion.utils.hashing import compute_directory_checksum, compute_file_checksum


class FullLoader:
    def __init__(
        self,
        adapter: BaseSourceAdapter,
        metadata_repo: Optional[MetadataRepository] = None,
        bronze_writer: Optional[BronzeIcebergWriter] = None,
        quality_validator: Optional[BronzeQualityValidator] = None,
        quarantine_manager: Optional[QuarantineManager] = None,
        **kwargs: Any,
    ) -> None:
        self.adapter = adapter
        self.metadata_repo = metadata_repo
        self.bronze_writer = bronze_writer
        self.quality_validator = quality_validator or BronzeQualityValidator()
        self.quarantine_manager = quarantine_manager or QuarantineManager(metadata_repo=self.metadata_repo)

    @staticmethod
    def _compute_source_checksum(config: SourceConfig) -> Optional[str]:
        path = config.local_path or config.local_fallback
        if not path or not os.path.exists(path):
            return None
        if os.path.isdir(path):
            pattern = (config.extra.get("file_pattern") if config.extra else None) or "*"
            return compute_directory_checksum(path, pattern=pattern)
        return compute_file_checksum(path)

    def execute(
        self,
        config: SourceConfig,
        run_id: str,
        batch_id: str,
        force_reprocess: bool = False,
        **kwargs: Any,
    ) -> IngestionResult:
        started_at = datetime.now(timezone.utc)
        staging = os.path.join(tempfile.gettempdir(), f"ingest_{config.source_id}_{batch_id}")
        os.makedirs(staging, exist_ok=True)
        total_records, chunks_processed = 0, 0

        try:
            # Bước 1: Tính SHA-256 checksum của file/thư mục nguồn
            checksum = self._compute_source_checksum(config)
            local_src = config.local_path or config.local_fallback

            # Bước 2: Kiểm tra chất lượng file đầu vào (nếu là file đơn trên đĩa)
            if local_src and os.path.isfile(local_src):
                v_res = self.quality_validator.validate_file(local_src, expected_columns=config.expected_columns)
                if not v_res.is_valid:
                    q_res = self.quarantine_manager.quarantine_artifact(
                        source_id=config.source_id,
                        file_path=local_src,
                        validation_result=v_res,
                        run_id=run_id,
                        batch_id=batch_id,
                    )
                    return IngestionResult(
                        source_id=config.source_id,
                        run_id=run_id,
                        batch_id=batch_id,
                        load_type=LoadStrategy.FULL,
                        status=IngestionStatus.FAILED,
                        records_quarantined=v_res.record_count,
                        error_type=v_res.error_type.value if v_res.error_type else "QUALITY_ERROR",
                        error_message=v_res.error_message,
                        started_at=started_at,
                        completed_at=datetime.now(timezone.utc),
                        artifact_uri=q_res.quarantined_uri,
                        source_metadata={"diagnostic_uri": q_res.diagnostic_uri},
                    )

            # Bước 3: Kiểm tra chống nạp trùng (Idempotency) nếu nguồn không đổi
            if not force_reprocess and checksum and self.metadata_repo:
                existing = self.metadata_repo.find_snapshot_by_checksum(config.source_id, checksum)
                if existing and existing.get("status") == IngestionStatus.SUCCESS.value:
                    if self.bronze_writer:
                        prior = self.metadata_repo.get_run(existing["run_id"])
                        if not prior or prior.get("status") != IngestionStatus.SUCCESS.value:
                            raise RuntimeError(f"Inconsistent snapshot metadata for {config.source_id}")
                        self.bronze_writer.verify_run(config.source_id, existing["run_id"], prior["records_extracted"])
                    return IngestionResult(
                        source_id=config.source_id,
                        run_id=run_id,
                        batch_id=batch_id,
                        load_type=LoadStrategy.FULL,
                        status=IngestionStatus.SKIPPED,
                        checksum=checksum,
                        started_at=started_at,
                        completed_at=datetime.now(timezone.utc),
                        source_metadata={"skipped_reason": "unchanged_snapshot"},
                    )

            # Bước 4: Đọc dữ liệu qua Adapter & ghi từng Chunk vào Iceberg Bronze
            source_file_label = os.path.basename(local_src or config.source_id)
            is_dir = bool(local_src and os.path.isdir(local_src))
            for chunk in self.adapter.extract_full(config, download_dir=staging):
                chunk_id = int(chunk.chunk_id)
                if self.bronze_writer and chunk.record_count != len(chunk.data):
                    raise RuntimeError("Chunk record_count differs from DataFrame length")

                if self.bronze_writer and chunk.data is not None:
                    self.bronze_writer.write_chunk(
                        source_id=config.source_id,
                        chunk_df=chunk.data,
                        run_id=run_id,
                        batch_id=batch_id,
                        source_checksum=chunk.checksum if is_dir else (checksum or chunk.checksum or "unknown"),
                        chunk_id=chunk_id,
                        source_snapshot_id=None,
                        source_file=source_file_label,
                    )
                if self.metadata_repo:
                    self.metadata_repo.save_checkpoint(
                        source_id=config.source_id,
                        run_id=run_id,
                        batch_id=batch_id,
                        chunk_id=chunk_id,
                        row_start=chunk.row_start,
                        row_end=chunk.row_end,
                        status=ChunkStatus.SUCCESS.value,
                        checksum=chunk.checksum,
                    )
                total_records += chunk.record_count
                chunks_processed += 1
                chunk.data = None

            # Bước 5: Xác nhận số dòng trên Iceberg & lưu lịch sử Snapshot vào PostgreSQL
            bronze_proof = (
                self.bronze_writer.verify_run(config.source_id, run_id, total_records)
                if self.bronze_writer
                else None
            )
            artifact_uri = f"local://{local_src}" if local_src else "no-artifact"
            size_bytes = os.path.getsize(local_src) if local_src and os.path.isfile(local_src) else 0

            if self.metadata_repo:
                self.metadata_repo.save_snapshot(
                    source_id=config.source_id,
                    checksum=checksum or "no-checksum",
                    size_bytes=size_bytes,
                    retrieved_at=datetime.now(timezone.utc).isoformat(),
                    run_id=run_id,
                    status=IngestionStatus.SUCCESS.value,
                    source_uri=artifact_uri,
                )
                self.metadata_repo.clear_checkpoints(config.source_id, run_id)

            return IngestionResult(
                source_id=config.source_id,
                run_id=run_id,
                batch_id=batch_id,
                load_type=LoadStrategy.FULL,
                status=IngestionStatus.SUCCESS,
                artifact_uri=artifact_uri,
                data_format=config.format,
                records_extracted=total_records,
                chunks_processed=chunks_processed,
                chunks_total=chunks_processed,
                checksum=checksum,
                started_at=started_at,
                completed_at=datetime.now(timezone.utc),
                source_metadata={"physical_run_id": run_id, "bronze_proof": bronze_proof},
            )

        except Exception as exc:
            return IngestionResult(
                source_id=config.source_id,
                run_id=run_id,
                batch_id=batch_id,
                load_type=LoadStrategy.FULL,
                status=IngestionStatus.FAILED,
                records_extracted=total_records,
                chunks_processed=chunks_processed,
                chunks_total=chunks_processed,
                started_at=started_at,
                completed_at=datetime.now(timezone.utc),
                error_message=str(exc),
                error_type=classify_error(exc).value,
            )
