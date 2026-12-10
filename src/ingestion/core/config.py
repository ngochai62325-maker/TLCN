"""Cấu hình nguồn dữ liệu nạp từ `config/ingestion/source_registry.yaml`."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from ingestion.core.enums import ArtifactFormat, LoadStrategy, SourceType


@dataclass(frozen=True)
class RetryConfig:
    max_attempts: int = 5
    initial_delay_seconds: float = 2.0
    max_delay_seconds: float = 60.0
    exponential_backoff: bool = True
    jitter: bool = True
    respect_retry_after: bool = True


@dataclass(frozen=True)
class ReadinessConfig:
    require_http_200: bool = True
    require_content_length: bool = False
    min_file_size_bytes: int = 0
    required_columns: List[str] = field(default_factory=list)
    expected_content_type: Optional[str] = None


@dataclass
class SourceConfig:
    source_id: str
    provider: str
    dataset: str
    source_type: SourceType
    load_strategy: LoadStrategy
    format: ArtifactFormat

    endpoint: Optional[str] = None
    local_path: Optional[str] = None
    local_fallback: Optional[str] = None

    chunk_size: int = 50_000
    encoding: str = "utf-8"

    readiness: ReadinessConfig = field(default_factory=ReadinessConfig)
    retry: RetryConfig = field(default_factory=RetryConfig)

    frequency: str = "annual"
    watermark_column: Optional[str] = None
    business_key: Optional[List[str]] = None
    partition_column: Optional[str] = None
    expected_columns: Optional[List[str]] = None
    adapter_class: Optional[str] = None
    extra: Dict[str, Any] = field(default_factory=dict)

    source_name: Optional[str] = None
    enabled: bool = True
    schema_status: str = "pending_adapter_profiling"
    expected_schema: Optional[Dict[str, Any]] = None
    aliases: List[str] = field(default_factory=list)
