"""Điểm vào chính của tầng Bronze (`IngestionEngine`): khóa nguồn -> gọi Adapter -> FullLoader -> ghi log PostgreSQL."""

from __future__ import annotations

import importlib
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

from ingestion.adapters.base_adapter import BaseSourceAdapter
from ingestion.config.registry import SourceRegistry
from ingestion.core.config import SourceConfig
from ingestion.core.enums import IngestionStatus, LoadStrategy
from ingestion.core.full_loader import FullLoader
from ingestion.core.result import IngestionResult
from ingestion.readiness.source_readiness import ReadinessChecker
from ingestion.storage.bronze_writer import BronzeIcebergWriter
from ingestion.storage.metadata_repository import MetadataRepository
from ingestion.utils.error_classifier import classify_error


class IngestionEngine:
    def __init__(
        self,
        registry: Optional[SourceRegistry] = None,
        metadata_repo: Optional[MetadataRepository] = None,
        bronze_writer: Optional[BronzeIcebergWriter] = None,
    ) -> None:
        self.metadata_repo = metadata_repo or MetadataRepository()
        self.registry = registry or SourceRegistry()
        self.bronze_writer = bronze_writer or BronzeIcebergWriter()
        self.readiness_checker = ReadinessChecker()
        self.registry.load()

    @classmethod
    def create_default(cls) -> "IngestionEngine":
        return cls()

    @staticmethod
    def _resolve_adapter(config: SourceConfig) -> BaseSourceAdapter:
        if not config.adapter_class:
            raise ValueError(f"Source '{config.source_id}' has no adapter_class configured.")
        module_path, class_name = config.adapter_class.rsplit(".", 1)
        module = importlib.import_module(module_path)
        return getattr(module, class_name)()

    def run_with_readiness_check(self, source_id: str, **kwargs: Any) -> IngestionResult:
        now = datetime.now(timezone.utc)
        config = self.registry.get_source(source_id)
        readiness = self.readiness_checker.check(config)
        if not readiness.ready:
            return IngestionResult(
                source_id=source_id,
                run_id=f"{source_id}_notready_{now.strftime('%Y%m%d%H%M%S')}",
                batch_id="none",
                load_type=config.load_strategy,
                status=IngestionStatus.NOT_READY,
                started_at=now,
                completed_at=datetime.now(timezone.utc),
                error_message=readiness.reason,
            )
        return self.run(source_id, **kwargs)

    def run(self, source_id: str, **kwargs: Any) -> IngestionResult:
        now = datetime.now(timezone.utc)
        run_id = f"{source_id}_{now.strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:8]}"
        batch_id = f"{source_id}_{now.strftime('%Y%m%d')}_{uuid.uuid4().hex[:4]}"

        try:
            with self.metadata_repo.source_lock(source_id):
                config = self.registry.get_source(source_id)
                self.metadata_repo.create_run(run_id, source_id, config.load_strategy.value, now)

                adapter = self._resolve_adapter(config)
                loader = FullLoader(adapter=adapter, metadata_repo=self.metadata_repo, bronze_writer=self.bronze_writer)
                result = loader.execute(config, run_id, batch_id, **kwargs)

                self.metadata_repo.complete_run(
                    run_id=run_id,
                    status=result.status.value,
                    records_extracted=result.records_extracted,
                    records_quarantined=result.records_quarantined,
                    chunks_processed=result.chunks_processed,
                    chunks_total=result.chunks_total,
                    completed_at=result.completed_at or datetime.now(timezone.utc),
                    artifact_uri=result.artifact_uri,
                    checksum=result.checksum,
                    error_message=result.error_message,
                    error_type=result.error_type,
                    source_metadata=result.source_metadata,
                )
                return result
        except Exception as exc:
            return IngestionResult(
                source_id=source_id,
                run_id=run_id,
                batch_id=batch_id,
                load_type=LoadStrategy.FULL,
                status=IngestionStatus.FAILED,
                started_at=now,
                completed_at=datetime.now(timezone.utc),
                error_message=str(exc),
                error_type=classify_error(exc).value,
            )
