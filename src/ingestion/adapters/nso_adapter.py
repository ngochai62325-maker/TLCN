"""Adapter đọc 13 file thống kê lúa gạo NSO/GSO (`V06.12.csv` .. `V06.24.csv`)."""

from __future__ import annotations

import glob
import os
from typing import Generator, List, Optional

import pandas as pd

from ingestion.adapters.base_adapter import BaseSourceAdapter, check_local_path
from ingestion.core.config import SourceConfig
from ingestion.core.result import DataChunk, ReadinessResult
from ingestion.storage.bronze_writer import sanitize_column_name
from ingestion.utils.error_classifier import DataQualityError, PermanentError, SchemaError
from ingestion.utils.hashing import compute_file_checksum


class NsoVietnamAdapter(BaseSourceAdapter):
    ENCODINGS = ["utf-8-sig", "utf-8", "latin-1", "cp1252"]

    def check_readiness(self, config: SourceConfig) -> ReadinessResult:
        target_dir, err = check_local_path(config, expect_dir=True)
        if err is not None:
            return err
        pattern = (config.extra.get("file_pattern") if config.extra else None) or "V06.*.csv"
        files = sorted(glob.glob(os.path.join(target_dir, pattern)))
        if not files:
            return ReadinessResult(ready=False, reason=f"No files matching '{pattern}' in {target_dir}")
        return ReadinessResult(
            ready=True,
            reason=f"Found {len(files)} NSO files",
            source_metadata={"path": target_dir, "file_count": len(files), "files": [os.path.basename(f) for f in files]},
        )

    def _read_csv_any_encoding(self, file_path: str, nrows: Optional[int] = None) -> pd.DataFrame:
        last_err = None
        for enc in self.ENCODINGS:
            try:
                return pd.read_csv(file_path, encoding=enc, dtype=str, nrows=nrows, low_memory=False)
            except UnicodeDecodeError as exc:
                last_err = exc
            except pd.errors.ParserError as exc:
                raise DataQualityError(f"Malformed CSV in '{os.path.basename(file_path)}': {exc}") from exc
        raise DataQualityError(f"Cannot decode '{os.path.basename(file_path)}': {last_err}")

    def extract_full(
        self,
        config: SourceConfig,
        download_dir: str,
        resume_chunk_id: Optional[int] = None,
        resume_row_start: Optional[int] = None,
    ) -> Generator[DataChunk, None, None]:
        target_dir = config.local_path or config.local_fallback
        if not target_dir or not os.path.exists(target_dir):
            raise FileNotFoundError(f"NSO directory not found: '{target_dir}'")
        if not os.path.isdir(target_dir):
            raise PermanentError(f"Expected NSO directory: '{target_dir}'")

        pattern = (config.extra.get("file_pattern") if config.extra else None) or "V06.*.csv"
        files = sorted(glob.glob(os.path.join(target_dir, pattern)))
        if not files:
            raise DataQualityError(f"No files matching '{pattern}' in '{target_dir}'")

        # Gom toàn bộ cột (union schema) của 13 file trước để bảng Bronze chứa đủ cột ngay từ chunk đầu
        union_columns: List[str] = []
        sanitized_map = {}
        for fp in files:
            if os.path.getsize(fp) == 0:
                continue
            for col in self._read_csv_any_encoding(fp, nrows=0).columns:
                clean = sanitize_column_name(col)
                if not clean or (clean in sanitized_map and sanitized_map[clean] != col):
                    raise SchemaError(f"NSO header sanitization collision: {col}")
                sanitized_map[clean] = col
                if col not in union_columns:
                    union_columns.append(col)

        chunk_id, row_start = 0, 0
        for fp in files:
            if os.path.getsize(fp) == 0:
                continue
            df = self._read_csv_any_encoding(fp)
            if len(df) == 0:
                continue
            if config.expected_columns:
                missing = [c for c in config.expected_columns if c not in df.columns]
                if missing:
                    raise SchemaError(f"Schema mismatch in '{os.path.basename(fp)}': {missing}")

            df = df.reindex(columns=union_columns).astype("string")
            df["_source_file"] = os.path.basename(fp)
            n = len(df)
            yield DataChunk(
                chunk_id=chunk_id,
                data=df,
                row_start=row_start,
                row_end=row_start + n - 1,
                record_count=n,
                checksum=compute_file_checksum(fp),
            )
            chunk_id += 1
            row_start += n
