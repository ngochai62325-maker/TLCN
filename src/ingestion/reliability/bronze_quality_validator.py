"""Kiểm tra chất lượng file đầu vào trước khi nạp Bronze."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import pandas as pd

from ingestion.core.enums import QuarantineErrorType
from ingestion.utils.hashing import compute_file_checksum


@dataclass
class ValidationResult:
    is_valid: bool
    error_type: Optional[QuarantineErrorType] = None
    error_message: Optional[str] = None
    file_size_bytes: int = 0
    calculated_checksum: Optional[str] = None
    record_count: int = 0
    line_number: Optional[int] = None
    corrupted_snippet: Optional[str] = None
    schema_diff: Optional[Dict[str, Any]] = None
    details: Dict[str, Any] = field(default_factory=dict)


class BronzeQualityValidator:
    """Kiểm tra file tồn tại, khác 0 byte, khớp checksum, đọc được và đủ cột bắt buộc."""

    @staticmethod
    def calculate_checksum(file_path: str, block_size: int = 65536) -> str:
        return compute_file_checksum(file_path, chunk_size=block_size)

    def validate_file(
        self,
        file_path: str,
        expected_checksum: Optional[str] = None,
        expected_columns: Optional[List[str]] = None,
        min_records: int = 1,
    ) -> ValidationResult:
        if not os.path.exists(file_path):
            return ValidationResult(False, QuarantineErrorType.CORRUPT_FILE, f"File does not exist: {file_path}")

        file_size = os.path.getsize(file_path)
        if file_size == 0:
            return ValidationResult(False, QuarantineErrorType.EMPTY_FILE, "File is empty (0 bytes)")

        checksum = self.calculate_checksum(file_path)
        if expected_checksum and checksum.lower() != expected_checksum.lower():
            return ValidationResult(
                False,
                QuarantineErrorType.CHECKSUM_MISMATCH,
                f"Checksum mismatch: expected {expected_checksum}, got {checksum}",
                file_size_bytes=file_size,
                calculated_checksum=checksum,
            )

        ext = os.path.splitext(file_path)[1].lower()
        if ext in (".csv", ".tsv", ".txt"):
            return self._validate_csv(file_path, file_size, checksum, expected_columns, min_records, "\t" if ext == ".tsv" else ",")

        return ValidationResult(True, file_size_bytes=file_size, calculated_checksum=checksum)

    @staticmethod
    def _validate_csv(
        file_path: str,
        file_size: int,
        checksum: str,
        expected_columns: Optional[List[str]],
        min_records: int,
        sep: str,
    ) -> ValidationResult:
        try:
            try:
                sample = pd.read_csv(file_path, sep=sep, nrows=100, encoding="utf-8-sig", on_bad_lines="error")
            except UnicodeDecodeError:
                sample = pd.read_csv(file_path, sep=sep, nrows=100, encoding="latin-1", on_bad_lines="error")
        except Exception as exc:
            return ValidationResult(
                False, QuarantineErrorType.PARSE_FAILURE, f"CSV parse error: {exc}", file_size, checksum
            )

        if expected_columns:
            actual_cols = {str(c).strip().lower() for c in sample.columns}
            missing = [c for c in expected_columns if c.strip().lower() not in actual_cols]
            if missing:
                return ValidationResult(
                    False,
                    QuarantineErrorType.SCHEMA_DRIFT,
                    f"Missing required columns: {missing}",
                    file_size,
                    checksum,
                    schema_diff={"missing_columns": missing},
                )

        if len(sample) < min_records:
            return ValidationResult(
                False,
                QuarantineErrorType.RECORD_COUNT_MISMATCH,
                f"Record count {len(sample)} < minimum {min_records}",
                file_size,
                checksum,
                record_count=len(sample),
            )

        return ValidationResult(True, file_size_bytes=file_size, calculated_checksum=checksum, record_count=len(sample))
