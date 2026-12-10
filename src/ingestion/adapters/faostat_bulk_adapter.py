"""Adapter đọc dữ liệu FAOSTAT (.csv hoặc .zip chứa .csv) theo từng lô (chunk)."""

from __future__ import annotations

import os
import zipfile
from typing import Generator, Optional

import pandas as pd

from ingestion.adapters.base_adapter import BaseSourceAdapter, check_local_path
from ingestion.core.config import SourceConfig
from ingestion.core.result import DataChunk, ReadinessResult
from ingestion.utils.error_classifier import DataQualityError, PermanentError, SchemaError
from ingestion.utils.hashing import compute_bytes_checksum


class FaostatBulkAdapter(BaseSourceAdapter):
    def check_readiness(self, config: SourceConfig) -> ReadinessResult:
        path, err = check_local_path(config, expect_dir=False)
        if err is not None:
            return err
        return ReadinessResult(ready=True, reason="FAOSTAT local file is ready", source_metadata={"path": path})

    @staticmethod
    def _resolve_csv(config: SourceConfig, staging_dir: str) -> str:
        path = config.local_path or config.local_fallback
        if not path or not os.path.exists(path):
            raise FileNotFoundError(f"FAOSTAT source not found: '{path}'")

        if os.path.isdir(path):
            csvs = [os.path.join(path, f) for f in os.listdir(path) if f.endswith(".csv")]
            if csvs:
                return max(csvs, key=os.path.getsize)
            zips = [os.path.join(path, f) for f in os.listdir(path) if f.endswith(".zip")]
            if zips:
                path = max(zips, key=os.path.getsize)
            else:
                raise DataQualityError(f"No CSV or ZIP file found in '{path}'")

        if path.lower().endswith(".zip"):
            try:
                with zipfile.ZipFile(path, "r") as zf:
                    csvs = [f for f in zf.infolist() if f.filename.endswith(".csv")]
                    if not csvs:
                        raise DataQualityError(f"No CSV found inside ZIP '{path}'")
                    largest = max(csvs, key=lambda x: x.file_size)
                    zf.extract(largest, staging_dir)
                    return os.path.join(staging_dir, largest.filename)
            except zipfile.BadZipFile as exc:
                raise DataQualityError(f"Invalid ZIP file '{path}': {exc}") from exc

        if path.lower().endswith(".csv"):
            return path
        raise PermanentError(f"Unsupported format for FAOSTAT: '{path}'")

    def extract_full(
        self,
        config: SourceConfig,
        download_dir: str,
        resume_chunk_id: Optional[int] = None,
        resume_row_start: Optional[int] = None,
    ) -> Generator[DataChunk, None, None]:
        os.makedirs(download_dir, exist_ok=True)
        csv_path = self._resolve_csv(config, download_dir)
        if os.path.getsize(csv_path) == 0:
            return

        raw_enc = config.encoding or "utf-8"
        encoding = "utf-8-sig" if raw_enc.lower().replace("-", "") == "utf8" else raw_enc
        chunk_size = config.chunk_size or 50_000

        try:
            reader = pd.read_csv(csv_path, chunksize=chunk_size, encoding=encoding, low_memory=False)
        except pd.errors.EmptyDataError:
            return
        except (pd.errors.ParserError, UnicodeDecodeError) as exc:
            raise DataQualityError(f"Malformed CSV in '{config.source_id}': {exc}") from exc

        chunk_id, row_start, checked_schema = 0, 0, False
        for chunk in reader:
            if not checked_schema and config.expected_columns:
                missing = [c for c in config.expected_columns if c not in chunk.columns]
                if missing:
                    raise SchemaError(f"Missing required columns in '{config.source_id}': {missing}")
                checked_schema = True

            n = len(chunk)
            row_end = row_start + n - 1
            chk = compute_bytes_checksum(chunk.to_csv(index=False).encode("utf-8"))
            yield DataChunk(chunk_id=chunk_id, data=chunk, row_start=row_start, row_end=row_end, record_count=n, checksum=chk)
            chunk_id += 1
            row_start += n
