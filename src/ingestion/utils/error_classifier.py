"""Phân cấp ngoại lệ và hàm phân loại lỗi cho tầng Bronze."""

from ingestion.core.enums import ErrorType


class PipelineError(Exception):
    pass


IngestionError = PipelineError


class TransientError(PipelineError):
    pass


class PermanentError(PipelineError):
    pass


class DataQualityError(PipelineError):
    pass


class SchemaError(PipelineError):
    pass


def classify_error(exception: Exception) -> ErrorType:
    if isinstance(exception, TransientError):
        return ErrorType.TRANSIENT
    if isinstance(exception, PermanentError):
        return ErrorType.PERMANENT
    if isinstance(exception, DataQualityError):
        return ErrorType.DATA_QUALITY
    if isinstance(exception, SchemaError):
        return ErrorType.SCHEMA
    if isinstance(exception, (ConnectionError, TimeoutError)):
        return ErrorType.TRANSIENT
    if isinstance(exception, (FileNotFoundError, ValueError)):
        return ErrorType.PERMANENT
    return ErrorType.SYSTEM
