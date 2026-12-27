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
    labels,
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


def test_fao_excludes_china_composite_and_localizes_countries():
    cfg = ServingConfig()

    def _handler(sql, params):
        return (
            [
                "year", "area_code", "area_name", "area_name_vi", "is_core_asia_5", "is_country_scope",
                "production_t", "area_ha", "reported_yield_kg_ha", "computed_yield_kg_ha",
                "paired_valid", "paired_production_t", "paired_area_ha",
            ],
            [
                (2023, "156", "China, mainland", "Trung Quốc", False, True, 206.0, 28.0, 7.3, 7.3, True, 206.0, 28.0),
                (2023, "158", "China, Taiwan Province of", "China, Taiwan Province of", False, True, 1.4, 0.2, 7.0, 7.0, True, 1.4, 0.2),
                (2023, "380", "Italy", "Italy", False, True, 1.2, 0.2, 6.0, 6.0, True, 1.2, 0.2),
                (2023, "724", "Spain", "Spain", False, True, 0.5, 0.1, 5.0, 5.0, True, 0.5, 0.1),
                (2023, "068", "Bolivia (Plurinational State of)", "Bolivia (Plurinational State of)", False, True, 0.6, 0.1, 6.0, 6.0, True, 0.6, 0.1),
            ],
        )

    conn = _FakeConn(_handler)
    df = queries.get_fao_production(conn, cfg, year_min=2023, year_max=2023, country_only=True)
    sql, _ = conn.calls[-1]
    assert "area_code <> '159'" in sql
    mapped = dict(zip(df["area_code"], df["area_name_vi"]))
    assert mapped["156"] == "Trung Quốc"
    assert mapped["158"] == "Đài Loan (Trung Quốc)"
    assert mapped["380"] == "Ý"
    assert mapped["724"] == "Tây Ban Nha"
    assert mapped["068"] == "Bolivia"


def test_usda_price_frame_handles_title_case_and_chronological_order():
    raw = pd.DataFrame([
        {"reference_year": 2018, "reference_period": "April", "location_vi": "Thái Lan", "commodity_class": "10-PERCENT BROKEN", "commodity_class_vi": "10-PERCENT BROKEN", "price_usd_t": 420.0},
        {"reference_year": 2018, "reference_period": "January", "location_vi": "Thái Lan", "commodity_class": "10-PERCENT BROKEN", "commodity_class_vi": "10-PERCENT BROKEN", "price_usd_t": 400.0},
        {"reference_year": 2018, "reference_period": "December", "location_vi": "Thái Lan", "commodity_class": "10-PERCENT BROKEN", "commodity_class_vi": "10-PERCENT BROKEN", "price_usd_t": 410.0},
        {"reference_year": 2018, "reference_period": "MARKETING", "location_vi": "Thái Lan", "commodity_class": "10-PERCENT BROKEN", "commodity_class_vi": "10-PERCENT BROKEN", "price_usd_t": 405.0},
    ])

    monthly, _ = labels.prepare_usda_price_frame(raw, "monthly")
    assert len(monthly) == 3
    assert monthly["period_label"].tolist() == ["01/2018", "04/2018", "12/2018"]
    assert pd.api.types.is_datetime64_any_dtype(monthly["time_axis"])

    marketing, _ = labels.prepare_usda_price_frame(raw, "marketing")
    assert len(marketing) == 1
    assert marketing["period_label"].tolist() == ["Niên vụ 2018"]

    combined, ordered_labels = labels.prepare_usda_price_frame(raw, "all")
    assert len(combined) == 4
    assert ordered_labels == ["01/2018", "04/2018", "12/2018", "NV 2018"]
    assert labels.localize_usda_commodity_class("10-PERCENT BROKEN") == "Gạo 10% tấm"
    assert labels.localize_usda_commodity_class("SUPER KERNAL BASMATI") == "Gạo Super Kernel Basmati"


def test_vn_market_variants_and_eval_period_filter():
    canonical, variants = labels.build_vn_market_variants(
        ["An Giang", "Hậu GIang", "Hậu Giang"],
        counts={"An Giang": 4159, "Hậu GIang": 12, "Hậu Giang": 708},
    )
    assert canonical == ["An Giang", "Hậu Giang"]
    assert variants["Hậu Giang"] == ["Hậu GIang", "Hậu Giang"]
    assert labels.canonicalize_vn_market("Hậu GIang") == "Hậu Giang"

    preds = pd.DataFrame({
        "month_key": [202301, 202312, 202401, 202512],
        "predicted_usd_t": [450.0, 620.0, 600.0, 355.0],
    })
    assert labels.filter_predictions_by_eval_period(preds, "2023")["month_key"].tolist() == [202301, 202312]
    assert labels.filter_predictions_by_eval_period(preds, "2024-2025")["month_key"].tolist() == [202401, 202512]
    assert len(labels.filter_predictions_by_eval_period(preds, "2023-2025")) == 4
    assert labels.format_month_key(201001) == "01/2010"


def test_nso_provincial_options_returns_only_existing_seasons_in_order():
    cfg = ServingConfig()

    def _handler(sql, params):
        if "min(year)" in sql:
            return ["min_year", "max_year"], [(1995, 2024)]
        return (
            ["geo_level", "season", "season_label_vi"],
            [
                ("province", "main_season", "Vụ mùa"),
                ("province", "winter_spring", "Đông xuân"),
                ("province", "summer_autumn_autumn_winter", "Hè thu và Thu đông"),
                ("province", "annual", "Cả năm"),
                ("region", "summer_autumn_autumn_winter", "Hè thu và Thu đông"),
                ("region", "annual", "Cả năm"),
                ("region", "main_season", "Vụ mùa"),
                ("region", "winter_spring", "Đông xuân"),
            ],
        )

    opts = queries.get_nso_provincial_options(_FakeConn(_handler), cfg)
    assert opts["min_year"] == 1995
    assert opts["max_year"] == 2024
    expected = [
        ("annual", "Cả năm"),
        ("winter_spring", "Đông xuân"),
        ("summer_autumn_autumn_winter", "Hè thu và Thu đông"),
        ("main_season", "Vụ mùa"),
    ]
    assert opts["seasons_by_geo"]["province"] == expected
    assert opts["seasons_by_geo"]["region"] == expected
    assert all(code != "summer_autumn" for code, _ in opts["seasons_by_geo"]["province"])
    assert all(code != "summer_autumn" for code, _ in opts["seasons_by_geo"]["region"])


def test_filter_valid_vn_quotes_excludes_zero_and_scale_outliers():
    raw = pd.DataFrame(
        {
            "price_vnd_kg": [0.0, 7.3, 26.5, 1000.0, 3650.0, 4900.0, 44000.0, None],
            "market": ["Kiên Giang", "Đồng Tháp", "Thái Bình", "Kiên Giang", "Kiên Giang", "An Giang", "Cần Thơ", "An Giang"],
        }
    )
    snapshot = raw.copy()
    filtered, excluded = labels.filter_valid_vn_quotes(raw)
    assert excluded == 4
    assert filtered["price_vnd_kg"].dropna().tolist() == [3650.0, 4900.0, 44000.0]
    assert filtered["price_vnd_kg"].isna().sum() == 1
    assert raw.equals(snapshot)
