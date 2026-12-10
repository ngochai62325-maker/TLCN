"""Adapter đọc file Excel giá lúa gạo nội địa IPSARD (`price_luagao.xlsx`)."""

from __future__ import annotations

import os
from typing import Generator, Optional

import openpyxl
import pandas as pd

from ingestion.adapters.base_adapter import BaseSourceAdapter, check_local_path
from ingestion.core.config import SourceConfig
from ingestion.core.result import DataChunk, ReadinessResult
from ingestion.utils.error_classifier import DataQualityError, PermanentError, SchemaError
from ingestion.utils.hashing import compute_file_checksum


class ThitruongNongsanAdapter(BaseSourceAdapter):
    def check_readiness(self, config: SourceConfig) -> ReadinessResult:
        path, err = check_local_path(config, expect_dir=False, extensions=(".xlsx", ".xls"))
        if err is not None:
            return err
        sheet = (config.extra.get("sheet_name") if config.extra else None) or "price_lua_gao"
        try:
            wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
            sheets = wb.sheetnames
            wb.close()
        except Exception as exc:
            return ReadinessResult(ready=False, reason=f"Failed to read workbook '{path}': {exc}")
        if sheet not in sheets:
            return ReadinessResult(ready=False, reason=f"Sheet '{sheet}' not found. Available: {sheets}")
        return ReadinessResult(ready=True, reason="ThitruongNongsan Excel file is ready", source_metadata={"path": path, "sheet_name": sheet})

    def extract_full(
        self,
        config: SourceConfig,
        download_dir: str,
        resume_chunk_id: Optional[int] = None,
        resume_row_start: Optional[int] = None,
    ) -> Generator[DataChunk, None, None]:
        path = config.local_path or config.local_fallback
        if not path or not os.path.exists(path):
            raise FileNotFoundError(f"Local file not found: '{path}'")
        if not path.lower().endswith((".xlsx", ".xls")):
            raise PermanentError(f"Expected Excel file, got '{path}'")
        if os.path.getsize(path) == 0:
            return

        sheet = (config.extra.get("sheet_name") if config.extra else None) or "price_lua_gao"
        try:
            df = pd.read_excel(path, sheet_name=sheet, engine="openpyxl")
        except Exception as exc:
            raise DataQualityError(f"Failed to read sheet '{sheet}' in '{path}': {exc}") from exc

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
