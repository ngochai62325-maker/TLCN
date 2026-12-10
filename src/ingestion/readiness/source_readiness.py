"""Kiểm tra file/thư mục nguồn local đã sẵn sàng trước khi nạp Bronze."""

import os

from ingestion.core.config import SourceConfig
from ingestion.core.enums import SourceType
from ingestion.core.result import ReadinessResult


class ReadinessChecker:
    def check(self, config: SourceConfig) -> ReadinessResult:
        if config.source_type != SourceType.LOCAL_FILE:
            return ReadinessResult(ready=False, reason=f"Unsupported source type: {config.source_type}")

        path = config.local_path or config.local_fallback
        if not path:
            return ReadinessResult(ready=False, reason="Missing local_path")
        if not os.path.exists(path):
            return ReadinessResult(ready=False, reason=f"File not found: {path}")
        if not os.access(path, os.R_OK):
            return ReadinessResult(ready=False, reason=f"File not readable: {path}")

        if os.path.isdir(path):
            files = [os.path.join(path, f) for f in os.listdir(path) if not f.startswith(".")]
            if not files:
                return ReadinessResult(ready=False, reason=f"Directory is empty: {path}")
            size = sum(os.path.getsize(f) for f in files if os.path.isfile(f))
            file_count = len(files)
        else:
            size = os.path.getsize(path)
            file_count = 1

        if size == 0:
            return ReadinessResult(ready=False, reason=f"File is empty (0 bytes): {path}")

        min_bytes = config.readiness.min_file_size_bytes if config.readiness else 0
        if min_bytes and size < min_bytes:
            return ReadinessResult(ready=False, reason=f"File size {size} < {min_bytes}")

        return ReadinessResult(
            ready=True,
            reason="Local file readiness check passed",
            source_metadata={"path": path, "size": size, "file_count": file_count},
        )
