"""Các đối tượng kết quả truyền giữa Adapter, FullLoader và Airflow."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from ingestion.core.enums import ArtifactFormat, IngestionStatus, LoadStrategy


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class DataChunk:
    chunk_id: int
    data: Any
    row_start: int
    row_end: int
    record_count: int
    checksum: Optional[str] = None


@dataclass
class ReadinessResult:
    ready: bool
    reason: str
    checked_at: datetime = field(default_factory=_utcnow)
    source_metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class IngestionResult:
    source_id: str
    run_id: str
    batch_id: str
    load_type: LoadStrategy
    status: IngestionStatus

    artifact_uri: Optional[str] = None
    manifest_uri: Optional[str] = None
    data_format: Optional[ArtifactFormat] = None

    records_extracted: int = 0
    records_quarantined: int = 0
    chunks_processed: int = 0
    chunks_total: int = 0

    checksum: Optional[str] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None

    watermark_before: Optional[Any] = None
    watermark_after: Optional[Any] = None

    source_metadata: Dict[str, Any] = field(default_factory=dict)
    error_message: Optional[str] = None
    error_type: Optional[str] = None
    manifest: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        out: Dict[str, Any] = {}
        for k, v in self.__dict__.items():
            if isinstance(v, datetime):
                out[k] = v.isoformat()
            elif isinstance(v, (LoadStrategy, IngestionStatus, ArtifactFormat)):
                out[k] = v.value
            else:
                out[k] = v
        return out
