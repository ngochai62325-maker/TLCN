"""Adapter đọc file Excel World Bank Pink Sheet (`CMO-Historical-Data-Monthly.xlsx`)."""

from __future__ import annotations

import os
from typing import Generator, List, Optional

import openpyxl
import pandas as pd

from ingestion.adapters.base_adapter import BaseSourceAdapter, check_local_path
from ingestion.core.config import SourceConfig
from ingestion.core.result import DataChunk, ReadinessResult
from ingestion.utils.error_classifier import DataQualityError, PermanentError, SchemaError
from ingestion.utils.hashing import compute_file_checksum


class WorldBankAdapter(BaseSourceAdapter):
    def check_readiness(self, config: SourceConfig) -> ReadinessResult:
        path, err = check_local_path(config, expect_dir=False, extensions=(".xlsx", ".xls"))
        if err is not None:
            return err
        sheet = (config.extra.get("sheet_name") if config.extra else None) or "Monthly Prices"
        try:
            wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
            sheets = wb.sheetnames
            wb.close()
        except Exception as exc:
            return ReadinessResult(ready=False, reason=f"Failed to inspect workbook '{path}': {exc}")
        if sheet not in sheets:
            return ReadinessResult(ready=False, reason=f"Sheet '{sheet}' not found. Available: {sheets}")
        return ReadinessResult(ready=True, reason="World Bank Excel file is ready", source_metadata={"path": path, "sheet_name": sheet})

    def extract_full(
        self,
        config: SourceConfig,
        download_dir: str,
        resume_chunk_id: Optional[int] = None,
        resume_row_start: Optional[int] = None,
    ) -> Generator[DataChunk, None, None]:
        path = config.local_path or config.local_fallback
        if not path or not os.path.exists(path):
            raise FileNotFoundError(f"World Bank file not found: '{path}'")
        if not path.lower().endswith((".xlsx", ".xls")):
            raise PermanentError(f"Expected Excel file, got '{path}'")
        if os.path.getsize(path) == 0:
            return

        sheet = (config.extra.get("sheet_name") if config.extra else None) or "Monthly Prices"
        try:
            wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
            if sheet not in wb.sheetnames:
                wb.close()
                raise DataQualityError(f"Sheet '{sheet}' not found in '{path}'")
            rows = list(wb[sheet].iter_rows(values_only=True))
            wb.close()
        except DataQualityError:
            raise
        except Exception as exc:
            raise DataQualityError(f"Failed to read sheet '{sheet}' in '{path}': {exc}") from exc

        if len(rows) < 7:
            raise DataQualityError(f"Sheet '{sheet}' has only {len(rows)} rows (need >= 7)")

        # Dòng 4 chứa tên hàng hóa, dòng 5 chứa đơn vị, dữ liệu bắt đầu từ dòng 6
        comm_row, unit_row, data_rows = rows[4], rows[5], rows[6:]
        col_names: List[str] = ["Period"]
        for i in range(1, len(comm_row)):
            comm = str(comm_row[i]).strip() if comm_row[i] is not None else f"Commodity_{i}"
            unit = str(unit_row[i]).strip() if unit_row[i] is not None else ""
            col_names.append(f"{comm} {unit}".strip() if unit else comm)

        df = pd.DataFrame(data_rows, columns=col_names)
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
