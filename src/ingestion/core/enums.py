"""Các kiểu liệt kê (Enum) dùng chung cho tầng Bronze."""

from enum import Enum


class LoadStrategy(str, Enum):
    FULL = "FULL"
    INCREMENTAL = "INCREMENTAL"


class IngestionStatus(str, Enum):
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    NOT_READY = "NOT_READY"
    NO_NEW_DATA = "NO_NEW_DATA"
    SKIPPED = "SKIPPED"
    IN_PROGRESS = "IN_PROGRESS"
    QUARANTINED = "QUARANTINED"


class ErrorType(str, Enum):
    TRANSIENT = "TRANSIENT"
    PERMANENT = "PERMANENT"
    DATA_QUALITY = "DATA_QUALITY"
    SCHEMA = "SCHEMA"
    SYSTEM = "SYSTEM"


class SourceType(str, Enum):
    LOCAL_FILE = "LOCAL_FILE"
    HTTP_BULK_ZIP = "HTTP_BULK_ZIP"
    HTTP_FILE = "HTTP_FILE"
    API = "API"


class ArtifactFormat(str, Enum):
    CSV = "CSV"
    EXCEL = "EXCEL"
    JSON = "JSON"
    PARQUET = "PARQUET"
    ZIP = "ZIP"


class ChunkStatus(str, Enum):
    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    QUARANTINED = "QUARANTINED"


class QuarantineErrorType(str, Enum):
    EMPTY_FILE = "EMPTY_FILE"
    CORRUPT_FILE = "CORRUPT_FILE"
    CHECKSUM_MISMATCH = "CHECKSUM_MISMATCH"
    SCHEMA_DRIFT = "SCHEMA_DRIFT"
    RECORD_COUNT_MISMATCH = "RECORD_COUNT_MISMATCH"
    PARSE_FAILURE = "PARSE_FAILURE"
