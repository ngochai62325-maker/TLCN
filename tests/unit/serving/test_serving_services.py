"""Unit tests cho lớp truy vấn thuần Python trong `serving/app/services/`."""
from __future__ import annotations

import ast
from pathlib import Path
import sys
from typing import Any

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[3]
SERVING_APP = ROOT / "serving" / "app"
for p in (ROOT, ROOT / "src", SERVING_APP):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from analytics import bi_serving  # noqa: E402
from config import ServingConfig  # noqa: E402
from services import (  # noqa: E402
    ALLOWED_TABLES,
    FORECAST_TABLES,
    GOLD_VIEW_TABLES,
    TableNotReadyError,
    TrinoConnectionError,
    check_health,
    load_dq19_reports,
    qualified_table,
    queries,
    validate_identifier,
)


class _FakeCursor:
    def __init__(self, handler):
        self._handler = handler
        self._rows: list[tuple] = []
        self.description: list[tuple[str]] | None = None
        self.closed = False

    def execute(self, sql: str, params: Any = None):
        cols, rows = self._handler(sql, params)
        self.description = [(c,) for c in cols]
        self._rows = rows

    def fetchall(self):
        return self._rows

    def close(self):
        self.closed = True


class _FakeConn:
    def __init__(self, handler):
        self._handler = handler
        self.calls: list[tuple[str, Any]] = []

    def cursor(self):
        def _wrapped(sql, params):
            self.calls.append((sql, params))
            return self._handler(sql, params)

        return _FakeCursor(_wrapped)


def test_services_package_never_imports_streamlit_or_ui():
    services_dir = SERVING_APP / "services"
    py_files = sorted(services_dir.rglob("*.py"))
    assert py_files
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name != "streamlit" and not alias.name.startswith("streamlit."), py_file
                    assert alias.name != "ui" and not alias.name.startswith("ui."), py_file
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                assert mod != "streamlit" and not mod.startswith("streamlit."), py_file
                assert mod != "ui" and not mod.startswith("ui."), py_file


def test_whitelist_matches_all_17_bi_serving_objects():
    assert len(GOLD_VIEW_TABLES) == 11
    assert len(FORECAST_TABLES) == 6
    assert GOLD_VIEW_TABLES == bi_serving.VIEW_NAMES
    assert FORECAST_TABLES == bi_serving.FORECAST_TABLE_NAMES
    assert ALLOWED_TABLES == frozenset((*bi_serving.VIEW_NAMES, *bi_serving.FORECAST_TABLE_NAMES))


def test_identifier_and_table_whitelist_block_injection():
    cfg = ServingConfig(trino_catalog="iceberg", trino_schema="bi_serving")
    assert qualified_table(cfg, "v_nso_national_annual") == "iceberg.bi_serving.v_nso_national_annual"

    for bad_table in ("users", "v_nso_national_annual; DROP TABLE x", "../secret", ""):
        with pytest.raises(ValueError):
            qualified_table(cfg, bad_table)

    for bad_ident in ("iceberg; DROP", "bi-serving", "1abc", ""):
        with pytest.raises(ValueError):
            validate_identifier(bad_ident)

    with pytest.raises(ValueError):
        qualified_table(ServingConfig(trino_schema="bad;schema"), "v_nso_national_annual")


def test_parameterized_queries_use_qmark_placeholders_and_enums():
    cfg = ServingConfig()
    conn = _FakeConn(lambda sql, params: (["col"], []))

    queries.get_nso_national_annual(conn, cfg, year_min=2000, year_max=2024)
    sql, params = conn.calls[-1]
    assert "iceberg.bi_serving.v_nso_national_annual" in sql
    assert "year >= ?" in sql and "year <= ?" in sql
    assert params == [2000, 2024]

    queries.get_nso_provincial(conn, cfg, year_min=2024, year_max=2024, geo_level="province", season="annual")
    sql, params = conn.calls[-1]
    assert "geo_level = ?" in sql and "season = ?" in sql
    assert params == [2024, 2024, "province", "annual"]

    evil_market = "An Giang' OR 1=1 --"
    queries.get_vn_quote(conn, cfg, markets=[evil_market, "Cần Thơ"])
    sql, params = conn.calls[-1]
    assert evil_market not in sql
    assert "market IN (?, ?)" in sql
    assert params == [evil_market, "Cần Thơ"]

    queries.get_trade_vn_bilateral(conn, cfg, direction="export", core_only=True)
    sql, params = conn.calls[-1]
    assert "direction = ?" in sql and "is_core_7_partners = TRUE" in sql
    assert params == ["export"]

    queries.get_forecast_multi_horizon_predictions(conn, cfg, strategy="recursive", horizon=3, models=["sarimax_exog"])
    sql, params = conn.calls[-1]
    assert "strategy = ?" in sql and "horizon = ?" in sql and "model_name IN (?)" in sql
    assert params == ["recursive", 3, "sarimax_exog"]

    with pytest.raises(ValueError):
        queries.get_nso_provincial(conn, cfg, geo_level="national")
    with pytest.raises(ValueError):
        queries.get_trade_vn_bilateral(conn, cfg, direction="both")
    with pytest.raises(ValueError):
        queries.get_forecast_future_2026(conn, cfg, strategy="hybrid")


def test_check_health_connected_missing_schema_and_inventory():
    cfg = ServingConfig()
    all_tables = [*GOLD_VIEW_TABLES, *FORECAST_TABLES]

    def _ok_handler(sql, params):
        if sql.startswith("SHOW TABLES"):
            return ["Table"], [(t,) for t in all_tables[:15]]
        if sql.startswith("SELECT count(*)"):
            return ["row_count"], [(42,)]
        return ["ok"], [(1,)]

    conn = _FakeConn(_ok_handler)
    health = check_health(conn, cfg)
    assert health["connected"] is True
    assert health["schema_exists"] is True
    assert len(health["existing_tables"]) == 15
    assert health["missing_tables"] == all_tables[15:]

    inv = queries.get_serving_inventory(conn, cfg)
    assert isinstance(inv, pd.DataFrame) and len(inv) == 17
    assert (inv["status"] == "Sẵn sàng").sum() == 15
    assert (inv["status"] == "Chưa đồng bộ").sum() == 2

    def _no_schema_handler(sql, params):
        if sql.startswith("SHOW TABLES"):
            raise RuntimeError("TrinoUserError(type=USER_ERROR, name=SCHEMA_NOT_FOUND, message='Schema does not exist')")
        return ["ok"], [(1,)]

    health_no_schema = check_health(_FakeConn(_no_schema_handler), cfg)
    assert health_no_schema["connected"] is True
    assert health_no_schema["schema_exists"] is False
    assert len(health_no_schema["missing_tables"]) == 17

    def _conn_err(sql, params):
        raise RuntimeError("Connection refused to trino:8080")

    with pytest.raises(TrinoConnectionError):
        queries.get_nso_national_annual(_FakeConn(_conn_err), cfg)

    def _missing_tbl(sql, params):
        raise RuntimeError("TABLE_NOT_FOUND: Table iceberg.bi_serving.v_nso_national_annual does not exist")

    with pytest.raises(TableNotReadyError):
        queries.get_nso_national_annual(_FakeConn(_missing_tbl), cfg)


def test_load_dq19_reports_real_and_missing_dirs(tmp_path):
    real_reports = load_dq19_reports(ROOT / "exports" / "forecast")
    assert real_reports["one_step"] is not None
    assert real_reports["one_step"]["overall_status"] == "PASS"
    assert real_reports["multi_horizon"] is not None
    assert real_reports["multi_horizon"]["overall_status"] == "PASS"

    missing_reports = load_dq19_reports(tmp_path / "nonexistent")
    assert missing_reports["one_step"] is None
    assert missing_reports["multi_horizon"] is None
    assert missing_reports["mart"] is None

    bad_dir = tmp_path / "bad_json"
    bad_dir.mkdir()
    (bad_dir / "dq19_cross_audit_report.json").write_text("{not valid json", encoding="utf-8")
    assert load_dq19_reports(bad_dir)["one_step"] is None
