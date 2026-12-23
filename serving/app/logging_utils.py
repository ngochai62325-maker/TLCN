"""Cấu hình ghi log có cấu trúc cho dashboard Streamlit (stdout + file xoay vòng).

Lưu ý kiến trúc: module này thuần Python, TUYỆT ĐỐI KHÔNG import `streamlit` hoặc `ui`.
"""
from __future__ import annotations

from datetime import datetime
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
import sys
from typing import Any
import uuid

ROOT_LOGGER_NAME = "tlcn_serving"
LOG_FILE_NAME = "serving.log"
LOG_FORMAT = "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
MAX_BYTES = 5 * 1024 * 1024
BACKUP_COUNT = 3


def generate_error_id() -> str:
    """Sinh mã định danh lỗi ngắn để đối chiếu giữa UI và log."""
    date_part = datetime.now().strftime("%Y%m%d")
    suffix = uuid.uuid4().hex[:6].upper()
    return f"ERR-{date_part}-{suffix}"


def _resolve_level(log_level: str) -> tuple[str, int]:
    name = (log_level or "INFO").strip().upper()
    numeric = getattr(logging, name, None)
    if not isinstance(numeric, int):
        return "INFO", logging.INFO
    return name, numeric


def configure_logging(
    log_level: str = "INFO",
    log_dir: Path | str | None = None,
) -> logging.Logger:
    """Thiết lập logger gốc `tlcn_serving` (idempotent cho cùng cấu hình)."""
    level_name, level_num = _resolve_level(log_level)
    resolved_log_file: str | None = None
    if log_dir is not None and str(log_dir).strip():
        resolved_log_file = str((Path(log_dir) / LOG_FILE_NAME).resolve(strict=False))

    config_key = (level_name, resolved_log_file)
    logger = logging.getLogger(ROOT_LOGGER_NAME)
    if getattr(logger, "_tlcn_config_key", None) == config_key and logger.handlers:
        return logger

    # Đóng và gỡ handler cũ trước khi gắn bộ mới (tránh nhân bản khi Streamlit rerun hoặc đổi tmp_path trong test).
    for old_handler in list(logger.handlers):
        logger.removeHandler(old_handler)
        try:
            old_handler.close()
        except Exception:
            pass

    logger.setLevel(level_num)
    logger.propagate = False
    formatter = logging.Formatter(LOG_FORMAT)

    stdout_handler = logging.StreamHandler(sys.stdout)
    stdout_handler.setLevel(level_num)
    stdout_handler.setFormatter(formatter)
    logger.addHandler(stdout_handler)

    if resolved_log_file is not None:
        log_path = Path(resolved_log_file)
        try:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            file_handler = RotatingFileHandler(
                log_path,
                maxBytes=MAX_BYTES,
                backupCount=BACKUP_COUNT,
                encoding="utf-8",
            )
            file_handler.setLevel(level_num)
            file_handler.setFormatter(formatter)
            logger.addHandler(file_handler)
        except OSError as exc:
            logger.warning(
                "Không thể mở file log tại %s (%s); tiếp tục chỉ ghi ra stdout.",
                log_path,
                exc,
            )

    logger._tlcn_config_key = config_key  # type: ignore[attr-defined]
    return logger


def log_exception(
    logger: logging.Logger,
    context: str,
    exc: BaseException,
    **extra: Any,
) -> str:
    """Ghi ngoại lệ kèm đầy đủ traceback và trả về mã `ERR-YYYYMMDD-XXXXXX`."""
    error_id = generate_error_id()
    extra_parts = [f"{k}={v!r}" for k, v in extra.items() if v is not None]
    extra_str = f" {' '.join(extra_parts)}" if extra_parts else ""
    logger.error(
        "error_id=%s context=%s%s error=%s: %s",
        error_id,
        context,
        extra_str,
        type(exc).__name__,
        exc,
        exc_info=(type(exc), exc, exc.__traceback__),
    )
    return error_id
