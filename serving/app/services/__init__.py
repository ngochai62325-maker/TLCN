"""Pure-Python data access layer (không phụ thuộc Streamlit)."""
from __future__ import annotations

from .db import (
    ALLOWED_TABLES,
    FORECAST_TABLES,
    GOLD_VIEW_TABLES,
    ServingDataError,
    TableNotReadyError,
    TrinoConnectionError,
    check_health,
    create_connection,
    execute_query,
    load_dq19_reports,
    qualified_table,
    validate_identifier,
)
from . import labels, queries

__all__ = [
    "ALLOWED_TABLES",
    "FORECAST_TABLES",
    "GOLD_VIEW_TABLES",
    "ServingDataError",
    "TableNotReadyError",
    "TrinoConnectionError",
    "check_health",
    "create_connection",
    "execute_query",
    "labels",
    "load_dq19_reports",
    "qualified_table",
    "queries",
    "validate_identifier",
]
