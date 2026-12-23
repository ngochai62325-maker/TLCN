"""Truy vấn tham số hóa cho toàn bộ 17 bảng trong `iceberg.bi_serving`.

Lưu ý kiến trúc: module này thuần Python, TUYỆT ĐỐI KHÔNG import `streamlit`.
Mọi tên bảng đi qua `qualified_table()` whitelist; mọi giá trị lọc dùng `?` placeholder.
"""
from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import pandas as pd

try:
    from config import ServingConfig
    from services.db import (
        FORECAST_TABLES,
        GOLD_VIEW_TABLES,
        check_health,
        execute_query,
        qualified_table,
    )
except ImportError:
    from serving.app.config import ServingConfig
    from serving.app.services.db import (
        FORECAST_TABLES,
        GOLD_VIEW_TABLES,
        check_health,
        execute_query,
        qualified_table,
    )

_ALLOWED_GEO_LEVELS = frozenset({"province", "region"})
_ALLOWED_DIRECTIONS = frozenset({"export", "import"})
_ALLOWED_STRATEGIES = frozenset({"direct", "recursive"})
_ALLOWED_SERIES_GROUPS = frozenset({"Gạo chuẩn quốc tế", "Vật tư & Năng lượng"})


def _append_range(
    clauses: list[str],
    params: list[Any],
    column: str,
    min_val: int | None,
    max_val: int | None,
) -> None:
    if min_val is not None:
        clauses.append(f"{column} >= ?")
        params.append(int(min_val))
    if max_val is not None:
        clauses.append(f"{column} <= ?")
        params.append(int(max_val))


def _append_in(
    clauses: list[str],
    params: list[Any],
    column: str,
    values: Sequence[str] | None,
) -> None:
    cleaned = [str(v) for v in (values or ()) if v is not None and str(v) != ""]
    if not cleaned:
        return
    placeholders = ", ".join("?" for _ in cleaned)
    clauses.append(f"{column} IN ({placeholders})")
    params.extend(cleaned)


def _where_sql(clauses: list[str]) -> str:
    return f" WHERE {' AND '.join(clauses)}" if clauses else ""


def _validate_enum(value: str | None, allowed: frozenset[str], label: str) -> str | None:
    if value is None:
        return None
    if value not in allowed:
        raise ValueError(f"Giá trị {label} không hợp lệ: {value!r} (chỉ nhận {sorted(allowed)})")
    return value


def get_serving_inventory(conn: Any, cfg: ServingConfig) -> pd.DataFrame:
    """Kiểm kê số dòng và trạng thái của toàn bộ 17 bảng trong `iceberg.bi_serving`."""
    health = check_health(conn, cfg)
    existing_set = set(health["existing_tables"])
    records: list[dict[str, Any]] = []

    for table_name in (*GOLD_VIEW_TABLES, *FORECAST_TABLES):
        group = "Phân tích Gold (v_*)" if table_name in GOLD_VIEW_TABLES else "Dự báo giá gạo (forecast_*)"
        if table_name not in existing_set:
            records.append(
                {
                    "table_name": table_name,
                    "group": group,
                    "status": "Chưa đồng bộ",
                    "row_count": None,
                }
            )
            continue
        fq = qualified_table(cfg, table_name)
        df = execute_query(conn, f"SELECT count(*) AS row_count FROM {fq}")
        count_val = int(df.iloc[0]["row_count"]) if not df.empty else 0
        records.append(
            {
                "table_name": table_name,
                "group": group,
                "status": "Sẵn sàng" if count_val > 0 else "Rỗng (0 dòng)",
                "row_count": count_val,
            }
        )

    return pd.DataFrame(records, columns=["table_name", "group", "status", "row_count"])


def get_nso_national_annual(
    conn: Any,
    cfg: ServingConfig,
    year_min: int | None = None,
    year_max: int | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "v_nso_national_annual")
    clauses: list[str] = []
    params: list[Any] = []
    _append_range(clauses, params, "year", year_min, year_max)
    sql = (
        "SELECT year, production_t, area_ha, publication, geography_scope, "
        f"production_present, area_present FROM {fq}{_where_sql(clauses)} ORDER BY year"
    )
    return execute_query(conn, sql, params)


def get_nso_national_seasonal(
    conn: Any,
    cfg: ServingConfig,
    year_min: int | None = None,
    year_max: int | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "v_nso_national_seasonal")
    clauses: list[str] = []
    params: list[Any] = []
    _append_range(clauses, params, "year", year_min, year_max)
    sql = (
        "SELECT year, season, production_t, season_label_vi, production_present "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY year, season"
    )
    return execute_query(conn, sql, params)


def get_nso_reported_yield(
    conn: Any,
    cfg: ServingConfig,
    year_min: int | None = None,
    year_max: int | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "v_nso_reported_yield")
    clauses: list[str] = []
    params: list[Any] = []
    _append_range(clauses, params, "year", year_min, year_max)
    sql = (
        "SELECT year, yield_kg_ha, publication, yield_present "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY year"
    )
    return execute_query(conn, sql, params)


def get_nso_provincial(
    conn: Any,
    cfg: ServingConfig,
    year_min: int | None = None,
    year_max: int | None = None,
    geo_level: str | None = None,
    season: str | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "v_nso_provincial")
    _validate_enum(geo_level, _ALLOWED_GEO_LEVELS, "geo_level")
    clauses: list[str] = []
    params: list[Any] = []
    _append_range(clauses, params, "year", year_min, year_max)
    if geo_level is not None:
        clauses.append("geo_level = ?")
        params.append(geo_level)
    if season is not None:
        clauses.append("season = ?")
        params.append(str(season))
    sql = (
        "SELECT year, geography_key, province_name_vi, geo_level, geo_level_vi, "
        "season, season_label_vi, area_ha, production_t, yield_kg_ha "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY year DESC, production_t DESC NULLS LAST"
    )
    return execute_query(conn, sql, params)


def get_fao_production(
    conn: Any,
    cfg: ServingConfig,
    year_min: int | None = None,
    year_max: int | None = None,
    core_only: bool = False,
    country_only: bool = True,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "v_fao_production")
    clauses: list[str] = []
    params: list[Any] = []
    _append_range(clauses, params, "year", year_min, year_max)
    if country_only:
        clauses.append("is_country_scope = TRUE")
    if core_only:
        clauses.append("is_core_asia_5 = TRUE")
    sql = (
        "SELECT year, area_code, area_name, area_name_vi, is_core_asia_5, is_country_scope, "
        "production_t, area_ha, reported_yield_kg_ha, computed_yield_kg_ha, "
        "paired_valid, paired_production_t, paired_area_ha "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY year, area_name_vi"
    )
    return execute_query(conn, sql, params)


def get_sua_components(
    conn: Any,
    cfg: ServingConfig,
    year_min: int | None = None,
    year_max: int | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "v_sua_components")
    clauses: list[str] = []
    params: list[Any] = []
    _append_range(clauses, params, "year", year_min, year_max)
    sql = (
        "SELECT year, element_code, metric, metric_vi, unit, value_t, aggregation_rule "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY year, element_code"
    )
    return execute_query(conn, sql, params)


def get_usda_psd(
    conn: Any,
    cfg: ServingConfig,
    my_min: int | None = None,
    my_max: int | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "v_usda_psd")
    clauses: list[str] = []
    params: list[Any] = []
    _append_range(clauses, params, "market_year", my_min, my_max)
    sql = (
        "SELECT market_year, crop_year, attribute, attribute_vi, unit, value, aggregation_rule "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY market_year, attribute"
    )
    return execute_query(conn, sql, params)


def get_wb_benchmark(
    conn: Any,
    cfg: ServingConfig,
    year_min: int | None = None,
    year_max: int | None = None,
    series_group: str | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "v_wb_benchmark")
    _validate_enum(series_group, _ALLOWED_SERIES_GROUPS, "series_group")
    clauses: list[str] = []
    params: list[Any] = []
    _append_range(clauses, params, "year", year_min, year_max)
    if series_group is not None:
        clauses.append("series_group = ?")
        params.append(series_group)
    sql = (
        "SELECT month_date, year, month_key, series_code, series_name_vi, series_group, "
        "unit, price_usd_t, observation_present, numeric_present, monthly_change_pct, volatility_12m_pct "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY month_key, series_code"
    )
    return execute_query(conn, sql, params)


def get_usda_price_reference(
    conn: Any,
    cfg: ServingConfig,
    year_min: int | None = None,
    year_max: int | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "v_usda_price_reference")
    clauses: list[str] = []
    params: list[Any] = []
    _append_range(clauses, params, "reference_year", year_min, year_max)
    sql = (
        "SELECT reference_year, reference_period, location, location_vi, "
        "commodity_class, commodity_class_vi, statistic_type, unit, price_usd_t, "
        "observation_present, numeric_present "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY reference_year, reference_period, location"
    )
    return execute_query(conn, sql, params)


def get_vn_quote_options(conn: Any, cfg: ServingConfig) -> dict[str, Any]:
    fq = qualified_table(cfg, "v_vn_quote")
    bounds = execute_query(conn, f"SELECT min(year) AS min_year, max(year) AS max_year FROM {fq}")
    markets_df = execute_query(conn, f"SELECT DISTINCT market FROM {fq} WHERE market IS NOT NULL ORDER BY market")
    commodities_df = execute_query(
        conn, f"SELECT DISTINCT commodity FROM {fq} WHERE commodity IS NOT NULL ORDER BY commodity"
    )
    price_types_df = execute_query(
        conn, f"SELECT DISTINCT price_type FROM {fq} WHERE price_type IS NOT NULL ORDER BY price_type"
    )
    min_year = int(bounds.iloc[0]["min_year"]) if not bounds.empty and pd.notna(bounds.iloc[0]["min_year"]) else 2021
    max_year = int(bounds.iloc[0]["max_year"]) if not bounds.empty and pd.notna(bounds.iloc[0]["max_year"]) else 2026
    return {
        "min_year": min_year,
        "max_year": max_year,
        "markets": markets_df["market"].astype(str).tolist() if not markets_df.empty else [],
        "commodities": commodities_df["commodity"].astype(str).tolist() if not commodities_df.empty else [],
        "price_types": price_types_df["price_type"].astype(str).tolist() if not price_types_df.empty else [],
    }


def get_vn_quote(
    conn: Any,
    cfg: ServingConfig,
    year_min: int | None = None,
    year_max: int | None = None,
    markets: Sequence[str] | None = None,
    commodities: Sequence[str] | None = None,
    price_types: Sequence[str] | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "v_vn_quote")
    clauses: list[str] = []
    params: list[Any] = []
    _append_range(clauses, params, "year", year_min, year_max)
    _append_in(clauses, params, "market", markets)
    _append_in(clauses, params, "commodity", commodities)
    _append_in(clauses, params, "price_type", price_types)
    sql = (
        "SELECT date, year, market, commodity, price_type, unit, currency, "
        "information_source, price_vnd_kg, days_since_previous_quote, series_label "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY date DESC, market, commodity"
    )
    return execute_query(conn, sql, params)


def get_trade_vn_bilateral(
    conn: Any,
    cfg: ServingConfig,
    year_min: int | None = None,
    year_max: int | None = None,
    direction: str | None = None,
    core_only: bool = False,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "v_trade_vn_bilateral")
    _validate_enum(direction, _ALLOWED_DIRECTIONS, "direction")
    clauses: list[str] = []
    params: list[Any] = []
    _append_range(clauses, params, "year", year_min, year_max)
    if direction is not None:
        clauses.append("direction = ?")
        params.append(direction)
    if core_only:
        clauses.append("is_core_7_partners = TRUE")
    sql = (
        "SELECT year, partner_code, partner_name, partner_name_vi, direction, direction_vi, "
        "is_core_7_partners, quantity_t, value_usd, unit_value_usd_t, paired_quantity_t, paired_value_usd "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY year DESC, value_usd DESC NULLS LAST"
    )
    return execute_query(conn, sql, params)


def get_forecast_predictions_1step(
    conn: Any,
    cfg: ServingConfig,
    models: Sequence[str] | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "forecast_predictions_1step")
    clauses: list[str] = []
    params: list[Any] = []
    _append_in(clauses, params, "model_name", models)
    sql = (
        "SELECT month_key, month_date, model_name, model_label_vi, split, "
        "actual_usd_t, predicted_usd_t, error_usd_t, abs_pct_error "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY month_key, model_name"
    )
    return execute_query(conn, sql, params)


def get_forecast_metrics_1step(
    conn: Any,
    cfg: ServingConfig,
    eval_period: str | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "forecast_metrics_1step")
    clauses: list[str] = []
    params: list[Any] = []
    if eval_period is not None:
        clauses.append("eval_period = ?")
        params.append(str(eval_period))
    sql = (
        "SELECT model_name, model_label_vi, eval_period, eval_period_vi, n_months, mae, rmse, mape "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY eval_period, mae"
    )
    return execute_query(conn, sql, params)


def get_forecast_multi_horizon_predictions(
    conn: Any,
    cfg: ServingConfig,
    strategy: str | None = None,
    horizon: int | None = None,
    models: Sequence[str] | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "forecast_multi_horizon_predictions")
    _validate_enum(strategy, _ALLOWED_STRATEGIES, "strategy")
    clauses: list[str] = []
    params: list[Any] = []
    if strategy is not None:
        clauses.append("strategy = ?")
        params.append(strategy)
    if horizon is not None:
        clauses.append("horizon = ?")
        params.append(int(horizon))
    _append_in(clauses, params, "model_name", models)
    sql = (
        "SELECT strategy, strategy_vi, horizon, origin_month_key, month_key, month_date, "
        "model_name, model_label_vi, split, actual_usd_t, predicted_usd_t, lower_95, upper_95, "
        "error_usd_t, abs_pct_error "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY strategy, horizon, month_key, model_name"
    )
    return execute_query(conn, sql, params)


def get_forecast_multi_horizon_metrics(
    conn: Any,
    cfg: ServingConfig,
    strategy: str | None = None,
    eval_period: str | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "forecast_multi_horizon_metrics")
    _validate_enum(strategy, _ALLOWED_STRATEGIES, "strategy")
    clauses: list[str] = []
    params: list[Any] = []
    if strategy is not None:
        clauses.append("strategy = ?")
        params.append(strategy)
    if eval_period is not None:
        clauses.append("eval_period = ?")
        params.append(str(eval_period))
    sql = (
        "SELECT strategy, strategy_vi, horizon, model_name, model_label_vi, eval_period, "
        "eval_period_vi, n_months, mae, rmse, mape, smape, mase_vs_naive_h "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY strategy, horizon, mae"
    )
    return execute_query(conn, sql, params)


def get_forecast_future_2026(
    conn: Any,
    cfg: ServingConfig,
    strategy: str | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "forecast_future_2026")
    _validate_enum(strategy, _ALLOWED_STRATEGIES, "strategy")
    clauses: list[str] = []
    params: list[Any] = []
    if strategy is not None:
        clauses.append("strategy = ?")
        params.append(strategy)
    sql = (
        "SELECT strategy, strategy_vi, horizon, origin_month_key, month_key, month_date, "
        "model_name, model_label_vi, predicted_usd_t, lower_95, upper_95, pi_method "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY strategy, model_name, horizon"
    )
    return execute_query(conn, sql, params)


def get_forecast_direct_vs_recursive(
    conn: Any,
    cfg: ServingConfig,
    eval_period: str | None = None,
) -> pd.DataFrame:
    fq = qualified_table(cfg, "forecast_direct_vs_recursive")
    clauses: list[str] = []
    params: list[Any] = []
    if eval_period is not None:
        clauses.append("eval_period = ?")
        params.append(str(eval_period))
    sql = (
        "SELECT horizon, model_name, model_label_vi, eval_period, eval_period_vi, n_months, "
        "direct_mae, recursive_mae, delta_mae_rec_minus_dir, pct_diff_mae, "
        "direct_rmse, recursive_rmse, direct_mape, recursive_mape, "
        "direct_mase, recursive_mase, winner "
        f"FROM {fq}{_where_sql(clauses)} ORDER BY eval_period, horizon, model_name"
    )
    return execute_query(conn, sql, params)
