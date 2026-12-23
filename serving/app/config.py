"""Cấu hình kết nối Trino và đường dẫn báo cáo kiểm định DQ19 cho dashboard."""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path


@dataclass(frozen=True)
class ServingConfig:
    trino_host: str = "trino"
    trino_port: int = 8080
    trino_catalog: str = "iceberg"
    trino_schema: str = "bi_serving"
    trino_user: str = "tlcn_streamlit"
    trino_http_scheme: str = "http"
    forecast_audit_dir: Path = Path("/data/forecast")
    query_timeout_seconds: int = 30
    log_level: str = "INFO"
    log_dir: Path = Path("/var/log/tlcn-serving")
    show_error_details: bool = False

    @property
    def trino_url(self) -> str:
        return f"{self.trino_http_scheme}://{self.trino_host}:{self.trino_port}"


def _parse_bool(raw: str | None, default: bool = False) -> bool:
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes"}


def load_config() -> ServingConfig:
    """Đọc cấu hình từ biến môi trường với giá trị mặc định cho Docker Compose."""
    return ServingConfig(
        trino_host=os.environ.get("TRINO_HOST", "trino").strip() or "trino",
        trino_port=int(os.environ.get("TRINO_PORT", "8080")),
        trino_catalog=os.environ.get("TRINO_CATALOG", "iceberg").strip() or "iceberg",
        trino_schema=os.environ.get("TRINO_SCHEMA", "bi_serving").strip() or "bi_serving",
        trino_user=os.environ.get("TRINO_USER", "tlcn_streamlit").strip() or "tlcn_streamlit",
        trino_http_scheme=os.environ.get("TRINO_HTTP_SCHEME", "http").strip() or "http",
        forecast_audit_dir=Path(os.environ.get("FORECAST_AUDIT_DIR", "/data/forecast")),
        query_timeout_seconds=int(os.environ.get("TRINO_QUERY_TIMEOUT", "30")),
        log_level=os.environ.get("SERVING_LOG_LEVEL", "INFO").strip().upper() or "INFO",
        log_dir=Path(os.environ.get("SERVING_LOG_DIR", "/var/log/tlcn-serving")),
        show_error_details=_parse_bool(os.environ.get("SERVING_SHOW_ERROR_DETAILS"), default=False),
    )
