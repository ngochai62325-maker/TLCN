"""Lớp cơ sở và hàm kiểm tra file nguồn dùng chung cho các Adapter tầng Bronze."""

from __future__ import annotations

from abc import ABC, abstractmethod
import os
from typing import Iterator, Tuple

from ingestion.core.config import SourceConfig
from ingestion.core.enums import SourceType
from ingestion.core.result import DataChunk, ReadinessResult


def check_local_path(
    config: SourceConfig,
    *,
    expect_dir: bool = False,
    extensions: Tuple[str, ...] = (),
) -> Tuple[Optional_path, Optional_res]:  # pragma: no cover
    """Hàm phụ trợ kiểm tra file/thư mục nguồn local đã sẵn sàng hay chưa."""


del check_local_path  # Định nghĩa đầy đủ ngay bên dưới


def check_local_path(
    config: SourceConfig,
    *,
    expect_dir: bool = False,
    extensions: Tuple[str, ...] = (),
) -> Tuple[str | None, ReadinessResult | None]:
    """Kiểm tra đường dẫn nguồn local: tồn tại, quyền đọc, kích thước > 0 và đúng đuôi file."""
    if config.source_type != SourceType.LOCAL_FILE:
        return None, ReadinessResult(ready=False, reason=f"Unsupported source_type: {config.source_type}")

    path = config.local_path or config.local_fallback
    if not path:
        return None, ReadinessResult(ready=False, reason=f"Missing local_path for {config.source_id}")
    if not os.path.exists(path):
        return None, ReadinessResult(ready=False, reason=f"Local path not found: {path}")
    if expect_dir and not os.path.isdir(path):
        return None, ReadinessResult(ready=False, reason=f"Expected directory, got file: {path}")
    if not expect_dir and os.path.isdir(path):
        return None, ReadinessResult(ready=False, reason=f"Expected file, got directory: {path}")
    if not os.access(path, os.R_OK):
        return None, ReadinessResult(ready=False, reason=f"Local path not readable: {path}")

    if os.path.isdir(path):
        files = [os.path.join(path, f) for f in os.listdir(path) if not f.startswith(".")]
        size = sum(os.path.getsize(f) for f in files if os.path.isfile(f))
    else:
        size = os.path.getsize(path)
        if extensions and not path.lower().endswith(extensions):
            return None, ReadinessResult(ready=False, reason=f"Unsupported extension for {path}")

    if size == 0:
        return None, ReadinessResult(ready=False, reason=f"Source is empty (0 bytes): {path}")

    min_bytes = config.readiness.min_file_size_bytes if config.readiness else 0
    if min_bytes and size < min_bytes:
        return None, ReadinessResult(ready=False, reason=f"File size {size} < min_file_size_bytes {min_bytes}")

    return path, None


class BaseSourceAdapter(ABC):
    """Giao diện chung của các Adapter đọc dữ liệu thô."""

    @abstractmethod
    def check_readiness(self, config: SourceConfig) -> ReadinessResult:
        """Kiểm tra nguồn dữ liệu đã sẵn sàng để đọc chưa."""

    @abstractmethod
    def extract_full(self, config: SourceConfig, *, download_dir: str) -> Iterator[DataChunk]:
        """Đọc toàn bộ dữ liệu nguồn và trả về từng DataChunk."""

    def get_artifact_checksum(self, artifact_path: str) -> str | None:
        return None
