"""Quản lý kết nối Trino, whitelist 17 bảng `iceberg.bi_serving` và đọc báo cáo DQ19.

Lưu ý kiến trúc: module này thuần Python, TUYỆT ĐỐI KHÔNG import `streamlit`.
"""
from __future__ import annotations

from collections.abc import Sequence
import json
import logging
from pathlib import Path
import re
from typing import Any

import pandas as pd

logger = logging.getLogger("tlcn_serving.services.db")

try:
    from config import ServingConfig
except ImportError:  # Hỗ trợ import theo đường dẫn package khi chạy unit test từ repo root.
    from serving.app.config import ServingConfig

_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

GOLD_VIEW_TABLES: tuple[str, ...] = (
    "v_nso_national_annual",
    "v_nso_national_seasonal",
    "v_nso_reported_yield",
    "v_nso_provincial",
    "v_fao_production",
    "v_sua_components",
    "v_usda_psd",
    "v_wb_benchmark",
    "v_usda_price_reference",
    "v_vn_quote",
    "v_trade_vn_bilateral",
)

FORECAST_TABLES: tuple[str, ...] = (
    "forecast_predictions_1step",
    "forecast_metrics_1step",
    "forecast_multi_horizon_predictions",
    "forecast_multi_horizon_metrics",
    "forecast_future_2026",
    "forecast_direct_vs_recursive",
)

ALLOWED_TABLES: frozenset[str] = frozenset((*GOLD_VIEW_TABLES, *FORECAST_TABLES))

_CONNECTION_MARKERS = (
    "connection refused",
    "failed to establish a new connection",
    "max retries exceeded",
    "name or service not known",
    "temporary failure in name resolution",
    "timed out",
    "timeout",
    "connectionerror",
    "unreachable",
)

_MISSING_OBJECT_MARKERS = (
    "table_not_found",
    "schema_not_found",
    "does not exist",
    "not found",
)


class ServingDataError(RuntimeError):
    """Lỗi truy vấn tầng serving chung."""


class TrinoConnectionError(ServingDataError):
    """Không kết nối được tới Trino coordinator."""


class TableNotReadyError(ServingDataError):
    """Schema hoặc bảng trong `iceberg.bi_serving` chưa được đồng bộ."""


def validate_identifier(name: str) -> str:
    """Xác thực tên catalog/schema hợp lệ để chặn SQL injection."""
    if not isinstance(name, str) or not _IDENT_RE.fullmatch(name):
        raise ValueError(f"Định danh SQL không hợp lệ: {name!r}")
    return name


def qualified_table(cfg: ServingConfig, table_name: str) -> str:
    """Trả về tên bảng đầy đủ sau khi kiểm tra whitelist và định danh."""
    if table_name not in ALLOWED_TABLES:
        raise ValueError(f"Bảng không nằm trong whitelist bi_serving: {table_name!r}")
    catalog = validate_identifier(cfg.trino_catalog)
    schema = validate_identifier(cfg.trino_schema)
    return f"{catalog}.{schema}.{table_name}"


def create_connection(cfg: ServingConfig) -> Any:
    """Khởi tạo kết nối Trino DBAPI."""
    import trino

    return trino.dbapi.connect(
        host=cfg.trino_host,
        port=cfg.trino_port,
        user=cfg.trino_user,
        catalog=validate_identifier(cfg.trino_catalog),
        schema=validate_identifier(cfg.trino_schema),
        http_scheme=cfg.trino_http_scheme,
        request_timeout=cfg.query_timeout_seconds,
    )


def _classify_error(exc: Exception) -> ServingDataError:
    err_name = str(getattr(exc, "error_name", "") or "").lower()
    message = str(exc)
    haystack = f"{type(exc).__name__} {err_name} {message}".lower()

    if any(marker in haystack for marker in _MISSING_OBJECT_MARKERS):
        return TableNotReadyError(f"Schema/bảng chưa sẵn sàng trên Trino: {message}")
    if any(marker in haystack for marker in _CONNECTION_MARKERS):
        return TrinoConnectionError(f"Không thể kết nối tới Trino: {message}")
    return ServingDataError(f"Lỗi truy vấn Trino: {message}")


def execute_query(conn: Any, sql: str, params: Sequence[Any] | None = None) -> pd.DataFrame:
    """Thực thi câu lệnh SQL có tham số hóa và trả về `pandas.DataFrame`."""
    cur = None
    try:
        cur = conn.cursor()
        if params:
            cur.execute(sql, list(params))
        else:
            cur.execute(sql)
        rows = cur.fetchall()
        columns = [desc[0] for desc in (cur.description or ())]
        return pd.DataFrame(rows, columns=columns)
    except ServingDataError:
        raise
    except Exception as exc:
        classified = _classify_error(exc)
        logger.warning("Trino query failed (%s): %s | sql=%s", type(classified).__name__, exc, sql[:240])
        raise classified from exc
    finally:
        if cur is not None:
            try:
                cur.close()
            except Exception:
                pass


def check_health(conn: Any, cfg: ServingConfig) -> dict[str, Any]:
    """Kiểm tra kết nối Trino và độ phủ 17 bảng trong `iceberg.bi_serving`."""
    execute_query(conn, "SELECT 1 AS ok")
    catalog = validate_identifier(cfg.trino_catalog)
    schema = validate_identifier(cfg.trino_schema)
    expected = (*GOLD_VIEW_TABLES, *FORECAST_TABLES)

    try:
        df = execute_query(conn, f"SHOW TABLES FROM {catalog}.{schema}")
        found = set(df.iloc[:, 0].astype(str).tolist()) if not df.empty else set()
        schema_exists = True
    except TableNotReadyError:
        found = set()
        schema_exists = False

    existing = [name for name in expected if name in found]
    missing = [name for name in expected if name not in found]
    return {
        "connected": True,
        "schema_exists": schema_exists,
        "existing_tables": existing,
        "missing_tables": missing,
        "total_expected": len(expected),
    }


def _read_json_safe(path: Path) -> dict[str, Any] | None:
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Không đọc được file kiểm định DQ19 tại %s: %s", path, exc)
        return None


def load_dq19_reports(audit_dir: Path | str) -> dict[str, Any]:
    """Đọc các báo cáo kiểm định chống rò rỉ DQ19 (read-only JSON)."""
    root = Path(audit_dir)
    return {
        "one_step": _read_json_safe(root / "dq19_cross_audit_report.json"),
        "multi_horizon": _read_json_safe(root / "multi_horizon" / "dq19_multi_horizon_audit.json"),
        "mart": _read_json_safe(root / "dq19_mart_report.json"),
        "audit_dir": str(root),
    }
