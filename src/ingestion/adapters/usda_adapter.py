"""Adapters đọc 2 nguồn USDA: Rice Yearbook (CSV) và PSD (`usda.xls` thực chất là bảng HTML)."""

from __future__ import annotations

import os
from typing import Generator, Optional

import pandas as pd

from ingestion.adapters.base_adapter import BaseSourceAdapter, check_local_path
from ingestion.core.config import SourceConfig
from ingestion.core.result import DataChunk, ReadinessResult
from ingestion.utils.error_classifier import DataQualityError, PermanentError, SchemaError
from ingestion.utils.hashing import compute_file_checksum


class UsdaRiceYearbookAdapter(BaseSourceAdapter):
    def check_readiness(self, config: SourceConfig) -> ReadinessResult:
        path, err = check_local_path(config, expect_dir=False)
        if err is not None:
            return err
        with open(path, "rb") as f:
            if b"\x00" in f.read(512):
                return ReadinessResult(ready=False, reason=f"Binary file detected, expected CSV: {path}")
        return ReadinessResult(ready=True, reason="USDA Rice Yearbook CSV is ready", source_metadata={"path": path})

    def extract_full(
        self,
        config: SourceConfig,
        download_dir: str,
        resume_chunk_id: Optional[int] = None,
        resume_row_start: Optional[int] = None,
    ) -> Generator[DataChunk, None, None]:
        path = config.local_path or config.local_fallback
        if not path or not os.path.exists(path):
            raise FileNotFoundError(f"USDA Rice Yearbook file not found: '{path}'")
        if os.path.getsize(path) == 0:
            return
        with open(path, "rb") as f:
            if b"\x00" in f.read(512):
                raise PermanentError(f"File '{path}' is binary, expected CSV.")

        chunk_id, row_start = 0, 0
        try:
            reader = pd.read_csv(path, chunksize=config.chunk_size or 50_000, encoding=config.encoding or "utf-8", low_memory=False)
            chk = compute_file_checksum(path)
            for chunk in reader:
                if config.expected_columns:
                    missing = [c for c in config.expected_columns if c not in chunk.columns]
                    if missing:
                        raise SchemaError(f"Missing required columns in '{path}': {missing}")
                chunk["_source_file"] = os.path.basename(path)
                n = len(chunk)
                yield DataChunk(chunk_id=chunk_id, data=chunk, row_start=row_start, row_end=row_start + n - 1, record_count=n, checksum=chk)
                chunk_id += 1
                row_start += n
        except SchemaError:
            raise
        except (pd.errors.ParserError, pd.errors.EmptyDataError, UnicodeDecodeError) as exc:
            raise DataQualityError(f"Malformed CSV in '{path}': {exc}") from exc


UsdaLocalAdapter = UsdaRiceYearbookAdapter


class UsdaPsdAdapter(BaseSourceAdapter):
    @staticmethod
    def detect_file_format(file_path: str) -> str:
        if not os.path.exists(file_path) or os.path.getsize(file_path) == 0:
            return "EMPTY"
        with open(file_path, "rb") as f:
            head = f.read(4096)
        low = head.lower()
        if any(tag in low for tag in (b"<html", b"<!doctype html", b"<table", b"<body")):
            return "HTML"
        if head.startswith(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"):
            return "EXCEL_BIFF"
        if head.startswith(b"PK\x03\x04"):
            return "EXCEL_OPENXML"
        try:
            text = head.decode("utf-8")
            if any(sep in text for sep in (",", "\t", ";", "\n")):
                return "CSV"
        except UnicodeDecodeError:
            pass
        return "UNSUPPORTED"

    def check_readiness(self, config: SourceConfig) -> ReadinessResult:
        path, err = check_local_path(config, expect_dir=False)
        if err is not None:
            return err
        fmt = self.detect_file_format(path)
        if fmt == "UNSUPPORTED":
            return ReadinessResult(ready=False, reason=f"Unsupported format for USDA PSD: {path}")
        return ReadinessResult(ready=True, reason=f"USDA PSD file ready ({fmt})", source_metadata={"path": path, "detected_format": fmt})

    def extract_full(
        self,
        config: SourceConfig,
        download_dir: str,
        resume_chunk_id: Optional[int] = None,
        resume_row_start: Optional[int] = None,
    ) -> Generator[DataChunk, None, None]:
        path = config.local_path or config.local_fallback
        if not path or not os.path.exists(path):
            raise FileNotFoundError(f"USDA PSD file not found: '{path}'")
        if os.path.getsize(path) == 0:
            return

        fmt = self.detect_file_format(path)
        try:
            if fmt == "HTML":
                tables = pd.read_html(path, encoding=config.encoding or "utf-8", flavor="lxml")
                if not tables:
                    raise DataQualityError(f"No HTML table found in '{path}'")
                df = tables[0]
            elif fmt in ("EXCEL_BIFF", "EXCEL_OPENXML"):
                df = pd.read_excel(path)
            elif fmt == "CSV":
                df = pd.read_csv(path, encoding=config.encoding or "utf-8")
            else:
                raise PermanentError(f"Unsupported format '{fmt}' for '{path}'")
        except (DataQualityError, PermanentError):
            raise
        except Exception as exc:
            raise DataQualityError(f"Failed to parse USDA PSD '{path}': {exc}") from exc

        df.dropna(how="all", inplace=True)
        if df.empty:
            return
        if config.expected_columns:
            missing = [c for c in config.expected_columns if c not in df.columns]
            if missing:
                raise SchemaError(f"Missing required columns in '{path}': {missing}")

        df["_source_file"] = os.path.basename(path)
        n = len(df)
        yield DataChunk(chunk_id=0, data=df, row_start=0, row_end=n - 1, record_count=n, checksum=compute_file_checksum(path))


__all__ = ["UsdaRiceYearbookAdapter", "UsdaLocalAdapter", "UsdaPsdAdapter"]
