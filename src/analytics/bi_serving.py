"""Trino BI Serving Layer — 11 Views & 6 Forecasting Iceberg Tables in `iceberg.bi_serving`.

Overview:
=========
Provides a unified, scalable, read-only SQL serving layer on top of the immutable
`iceberg.gold_local` tables plus materialized Iceberg tables for 1-step, multi-horizon
(1–6m Direct & Recursive), and 01–06/2026 forecast outputs. Both Power BI Desktop
(via Power Query M `fnQueryTrino` calling `/v1/statement`) and DBeaver (via JDBC)
query the exact same `iceberg.bi_serving` views and tables.
"""
from __future__ import annotations

import csv
from decimal import Decimal
import json
import math
from pathlib import Path
import time
import urllib.request
from urllib.parse import urlparse

from gold.spec import SUA
from gold.views import trino_endpoint

SERVING_SCHEMA = "bi_serving"
DEFAULT_FORECAST_DIR = Path(__file__).resolve().parents[2] / "exports" / "forecast"
INSERT_BATCH_SIZE = 150

MODEL_LABELS_VI = {
    "naive": "Naive (Baseline)",
    "sarima": "SARIMA",
    "xgb_base": "XGBoost Cơ bản",
    "xgb_competitor": "XGBoost Đối thủ",
    "sarimax_exog": "SARIMAX Ngoại sinh",
}

EVAL_PERIOD_LABELS_VI = {
    "2023-2025": "Toàn giai đoạn (2023–2025)",
    "2023": "Năm 2023 (Biến động mạnh)",
    "2024-2025": "Giai đoạn 2024–2025",
}

STRATEGY_LABELS_VI = {
    "direct": "Trực tiếp (Direct)",
    "recursive": "Đệ quy (Recursive)",
}

FORECAST_TABLE_NAMES = (
    "forecast_predictions_1step",
    "forecast_metrics_1step",
    "forecast_multi_horizon_predictions",
    "forecast_multi_horizon_metrics",
    "forecast_future_2026",
    "forecast_direct_vs_recursive",
)

VIEW_NAMES = (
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


def _geo_label_expr(alias: str = "g") -> str:
    """Extract clean UTF-8 display label from `dim_source_geography.source_labels_json`.

    Uses `ARRAY(MAP(VARCHAR, VARCHAR))` (never `ARRAY(ROW(...))`) because JSON object
    field order may vary. Prefers `role = 'candidate'` (clean Vietnamese NSO names).
    """
    parsed = f"CAST(json_parse({alias}.source_labels_json) AS ARRAY(MAP(VARCHAR, VARCHAR)))"
    return (
        f"COALESCE("
        f"element_at(filter({parsed}, x -> x['role'] = 'candidate'), 1)['label'], "
        f"element_at({parsed}, 1)['label'], "
        f"{alias}.source_identity"
        f")"
    )


def _trino_json(url: str, data: bytes | None = None, headers: dict | None = None, timeout: int = 30) -> dict:
    req = urllib.request.Request(url, data=data, headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read(16 * 1024 * 1024 + 1)
    if len(body) > 16 * 1024 * 1024:
        raise RuntimeError("Trino response exceeded 16 MiB fetch budget")
    return json.loads(body)


def trino_execute(
    sql: str,
    trino_url: str | None = None,
    user: str = "tlcn_serving",
    catalog: str = "iceberg",
    schema: str | None = None,
    max_rows: int = 50000,
    max_seconds: int = 180,
) -> dict:
    """Execute a SQL statement via Trino REST `/v1/statement` and return rows/columns."""
    endpoint = (trino_url or trino_endpoint()).rstrip("/")
    headers = {
        "X-Trino-User": user,
        "X-Trino-Catalog": catalog,
        "Content-Type": "text/plain; charset=utf-8",
    }
    if schema:
        headers["X-Trino-Schema"] = schema

    started = time.monotonic()
    payload = _trino_json(endpoint + "/v1/statement", data=sql.encode("utf-8"), headers=headers)
    rows: list[list] = []
    columns: list[dict] = []
    base_parts = urlparse(endpoint)

    def _checked_uri(uri: str) -> str:
        target = urlparse(uri)
        if (target.scheme, target.hostname, target.port) != (
            base_parts.scheme,
            base_parts.hostname,
            base_parts.port,
        ):
            raise RuntimeError(f"Unexpected Trino polling host: {uri}")
        return uri

    try:
        while True:
            if payload.get("error"):
                err = payload["error"]
                raise RuntimeError(
                    f"Trino {payload.get('id')} {err.get('errorName')}: {err.get('message')}"
                )
            if payload.get("columns"):
                columns = payload["columns"]
            if payload.get("data"):
                rows.extend(payload["data"])
            if len(rows) > max_rows:
                raise RuntimeError(f"Trino result exceeded max_rows={max_rows}")
            if time.monotonic() - started > max_seconds:
                raise RuntimeError(f"Trino statement exceeded max_seconds={max_seconds}")
            next_uri = payload.get("nextUri")
            if not next_uri:
                return {
                    "query_id": payload.get("id"),
                    "columns": columns,
                    "rows": rows,
                    "stats": payload.get("stats", {}),
                    "elapsed_seconds": time.monotonic() - started,
                }
            payload = _trino_json(_checked_uri(next_uri), headers={"X-Trino-User": user})
    except Exception:
        next_uri = payload.get("nextUri")
        if next_uri:
            try:
                req = urllib.request.Request(
                    _checked_uri(next_uri), method="DELETE", headers={"X-Trino-User": user}
                )
                with urllib.request.urlopen(req, timeout=5):
                    pass
            except Exception:
                pass
        raise


def _fao_country_vi_case(col: str) -> str:
    return f"""CASE {col}
        WHEN '356' THEN 'Ấn Độ'
        WHEN '360' THEN 'Indonesia'
        WHEN '586' THEN 'Pakistan'
        WHEN '704' THEN 'Việt Nam'
        WHEN '764' THEN 'Thái Lan'
        WHEN '156' THEN 'Trung Quốc'
        WHEN '159' THEN 'Trung Quốc'
        WHEN '050' THEN 'Bangladesh'
        WHEN '104' THEN 'Myanmar'
        WHEN '608' THEN 'Philippines'
        WHEN '116' THEN 'Campuchia'
        WHEN '392' THEN 'Nhật Bản'
        WHEN '410' THEN 'Hàn Quốc'
        WHEN '076' THEN 'Brazil'
        WHEN '840' THEN 'Hoa Kỳ'
        WHEN '818' THEN 'Ai Cập'
        WHEN '566' THEN 'Nigeria'
        WHEN '418' THEN 'Lào'
        WHEN '458' THEN 'Malaysia'
        WHEN '524' THEN 'Nepal'
        WHEN '144' THEN 'Sri Lanka'
        WHEN '604' THEN 'Peru'
        WHEN '170' THEN 'Colombia'
        WHEN '380' THEN 'Ý'
        WHEN '724' THEN 'Tây Ban Nha'
        WHEN '036' THEN 'Úc'
        ELSE NULL
    END"""


def _partner_vi_case(col: str) -> str:
    return f"""CASE {col}
        WHEN '156' THEN 'Trung Quốc'
        WHEN '458' THEN 'Malaysia'
        WHEN '608' THEN 'Philippines'
        WHEN '360' THEN 'Indonesia'
        WHEN '384' THEN 'Bờ Biển Ngà'
        WHEN '288' THEN 'Ghana'
        WHEN '702' THEN 'Singapore'
        WHEN '116' THEN 'Campuchia'
        WHEN '356' THEN 'Ấn Độ'
        WHEN '764' THEN 'Thái Lan'
        WHEN '840' THEN 'Hoa Kỳ'
        WHEN '392' THEN 'Nhật Bản'
        WHEN '410' THEN 'Hàn Quốc'
        WHEN '250' THEN 'Pháp'
        WHEN '276' THEN 'Đức'
        WHEN '036' THEN 'Úc'
        WHEN '586' THEN 'Pakistan'
        WHEN '104' THEN 'Myanmar'
        WHEN '418' THEN 'Lào'
        WHEN '528' THEN 'Hà Lan'
        WHEN '826' THEN 'Anh'
        WHEN '643' THEN 'Nga'
        WHEN '344' THEN 'Hồng Kông'
        WHEN '784' THEN 'UAE'
        WHEN '682' THEN 'Ả Rập Xê Út'
        WHEN '368' THEN 'Iraq'
        WHEN '686' THEN 'Senegal'
        WHEN '120' THEN 'Cameroon'
        WHEN '508' THEN 'Mozambique'
        WHEN '710' THEN 'Nam Phi'
        WHEN '192' THEN 'Cuba'
        WHEN '050' THEN 'Bangladesh'
        ELSE NULL
    END"""


def view_definitions() -> dict[str, str]:
    """Return ordered dict mapping serving table name -> CTAS Iceberg Parquet Trino SQL.

    Note: Trino 448's Iceberg REST catalog does not support `CREATE VIEW`, so the 11
    `v_*` objects are materialized as Iceberg Parquet tables in `iceberg.bi_serving`
    (read-only `SELECT` over `iceberg.gold_local.*`).
    """
    ns = f"iceberg.{SERVING_SCHEMA}"
    gold = "iceberg.gold_local"
    geo_label = _geo_label_expr("g")
    partner_label = _geo_label_expr("par")

    sua_metric_case = " ".join(f"WHEN '{code}' THEN '{metric}'" for code, metric in SUA.items())

    views: dict[str, str] = {}

    views["v_nso_national_annual"] = f"""CREATE TABLE {ns}.v_nso_national_annual WITH (format = 'PARQUET') AS
SELECT
    CAST(f.year_key AS INTEGER) AS year,
    MAX(CASE WHEN f.measure = 'production' THEN CAST(f.value AS DOUBLE) END) AS production_t,
    MAX(CASE WHEN f.measure = 'area' THEN CAST(f.value AS DOUBLE) END) AS area_ha,
    'V06.12.csv' AS publication,
    'national' AS geography_scope,
    count_if(f.measure = 'production') > 0 AS production_present,
    count_if(f.measure = 'area') > 0 AS area_present
FROM {gold}.fact_nso_observation f
JOIN {gold}.dim_source_geography g
    ON f.geography_key = g.geography_key
WHERE f.source_table = 'V06.12.csv'
  AND g.source_level = 'national'
  AND f.season = 'annual'
  AND f.statistic_kind = 'quantity'
  AND f.measure IN ('production', 'area')
GROUP BY f.year_key"""

    views["v_nso_national_seasonal"] = f"""CREATE TABLE {ns}.v_nso_national_seasonal WITH (format = 'PARQUET') AS
SELECT
    CAST(f.year_key AS INTEGER) AS year,
    f.season AS season,
    CAST(f.value AS DOUBLE) AS production_t,
    'V06.12.csv' AS publication,
    'national' AS geography_scope,
    TRUE AS production_present,
    CASE f.season
        WHEN 'winter_spring' THEN 'Đông xuân'
        WHEN 'summer_autumn' THEN 'Hè thu'
        WHEN 'summer_autumn_autumn_winter' THEN 'Hè thu và Thu đông'
        WHEN 'main_season' THEN 'Vụ mùa'
        ELSE f.season
    END AS season_label_vi
FROM {gold}.fact_nso_observation f
JOIN {gold}.dim_source_geography g
    ON f.geography_key = g.geography_key
WHERE f.source_table = 'V06.12.csv'
  AND g.source_level = 'national'
  AND f.season <> 'annual'
  AND f.statistic_kind = 'quantity'
  AND f.measure = 'production'"""

    views["v_nso_reported_yield"] = f"""CREATE TABLE {ns}.v_nso_reported_yield WITH (format = 'PARQUET') AS
SELECT
    CAST(f.year_key AS INTEGER) AS year,
    CAST(f.value AS DOUBLE) AS yield_kg_ha,
    'V06.14.csv' AS publication,
    TRUE AS yield_present
FROM {gold}.fact_nso_observation f
JOIN {gold}.dim_source_geography g
    ON f.geography_key = g.geography_key
WHERE f.source_table = 'V06.14.csv'
  AND g.source_level = 'national'
  AND f.season = 'annual'
  AND f.statistic_kind = 'quantity'
  AND f.measure = 'yield'"""

    # Note: NSO geography_key includes source_table in identity_scope, so the same
    # province has different geography_key across V06.13 (area), V06.14 (yield), V06.15 (production).
    # Always GROUP BY source_geography_key + clean candidate name + source_level + season.
    views["v_nso_provincial"] = f"""CREATE TABLE {ns}.v_nso_provincial WITH (format = 'PARQUET') AS
SELECT
    CAST(f.year_key AS INTEGER) AS year,
    f.source_geography_key AS geography_key,
    {geo_label} AS province_name_vi,
    g.source_level AS geo_level,
    CASE g.source_level
        WHEN 'province' THEN 'Tỉnh/TP'
        WHEN 'region' THEN 'Vùng kinh tế'
        ELSE g.source_level
    END AS geo_level_vi,
    f.season AS season,
    CASE f.season
        WHEN 'annual' THEN 'Cả năm'
        WHEN 'winter_spring' THEN 'Đông xuân'
        WHEN 'summer_autumn' THEN 'Hè thu'
        WHEN 'summer_autumn_autumn_winter' THEN 'Hè thu và Thu đông'
        WHEN 'main_season' THEN 'Vụ mùa'
        ELSE f.season
    END AS season_label_vi,
    MAX(CASE WHEN f.measure = 'area' THEN CAST(f.value AS DOUBLE) END) AS area_ha,
    MAX(CASE WHEN f.measure = 'production' THEN CAST(f.value AS DOUBLE) END) AS production_t,
    MAX(CASE WHEN f.measure = 'yield' THEN CAST(f.value AS DOUBLE) END) AS yield_kg_ha
FROM {gold}.fact_nso_observation f
JOIN {gold}.dim_source_geography g
    ON f.geography_key = g.geography_key
WHERE f.source_table IN (
    'V06.13.csv','V06.14.csv','V06.15.csv',
    'V06.16.csv','V06.17.csv','V06.18.csv',
    'V06.19.csv','V06.20.csv','V06.21.csv',
    'V06.22.csv','V06.23.csv','V06.24.csv'
)
  AND g.source_level IN ('province', 'region')
  AND f.statistic_kind = 'quantity'
  AND f.measure IN ('area', 'production', 'yield')
GROUP BY
    f.year_key,
    f.source_geography_key,
    {geo_label},
    g.source_level,
    f.season"""

    views["v_fao_production"] = f"""CREATE TABLE {ns}.v_fao_production WITH (format = 'PARQUET') AS
WITH pivoted AS (
    SELECT
        CAST(f.year_key AS INTEGER) AS year,
        f.geography_key,
        g.source_identity AS area_code,
        {geo_label} AS area_name,
        f.product_key,
        p.source_identity AS product_code,
        MAX(CASE WHEN t.source_metric_id = '5510' THEN CAST(f.value AS DOUBLE) END) AS production_t,
        MAX(CASE WHEN t.source_metric_id = '5312' THEN CAST(f.value AS DOUBLE) END) AS area_ha,
        MAX(CASE WHEN t.source_metric_id = '5412' THEN CAST(f.value AS DOUBLE) END) AS reported_yield_kg_ha,
        count_if(t.source_metric_id = '5510') > 0 AS production_present,
        count_if(t.source_metric_id = '5312') > 0 AS area_present,
        count_if(t.source_metric_id = '5412') > 0 AS yield_present
    FROM {gold}.fact_fao_production_observation f
    JOIN {gold}.dim_observation_type t
        ON f.observation_type_key = t.observation_type_key
    JOIN {gold}.dim_source_geography g
        ON f.geography_key = g.geography_key
    JOIN {gold}.dim_source_product p
        ON f.product_key = p.product_key
    WHERE g.identity_namespace = 'faostat_m49'
      AND p.identity_namespace = 'faostat_cpc'
      AND p.source_identity = '0113'
    GROUP BY
        f.year_key,
        f.geography_key,
        g.source_identity,
        {geo_label},
        f.product_key,
        p.source_identity
)
SELECT
    year,
    geography_key,
    area_code,
    area_name,
    COALESCE({_fao_country_vi_case('area_code')}, area_name) AS area_name_vi,
    area_code IN ('356','360','586','704','764') AS is_core_asia_5,
    COALESCE(TRY_CAST(area_code AS INTEGER) < 900, FALSE) AS is_country_scope,
    product_key,
    product_code,
    production_t,
    area_ha,
    reported_yield_kg_ha,
    CASE WHEN area_ha > 0 AND production_t IS NOT NULL THEN 1000.0 * production_t / area_ha END AS computed_yield_kg_ha,
    production_present,
    area_present,
    yield_present,
    (production_t IS NOT NULL AND area_ha IS NOT NULL AND area_ha > 0) AS paired_valid,
    CASE WHEN production_t IS NOT NULL AND area_ha IS NOT NULL AND area_ha > 0 THEN production_t END AS paired_production_t,
    CASE WHEN production_t IS NOT NULL AND area_ha IS NOT NULL AND area_ha > 0 THEN area_ha END AS paired_area_ha
FROM pivoted"""

    views["v_sua_components"] = f"""CREATE TABLE {ns}.v_sua_components WITH (format = 'PARQUET') AS
SELECT
    CAST(f.year_key AS INTEGER) AS year,
    f.geography_key,
    g.source_identity AS area_code,
    f.product_key,
    p.source_identity AS product_code,
    t.source_metric_id AS element_code,
    CASE t.source_metric_id {sua_metric_case} ELSE t.source_metric_id END AS metric,
    CASE t.source_metric_id
        WHEN '5510' THEN 'Sản xuất'
        WHEN '5141' THEN 'Tiêu dùng lương thực'
        WHEN '5113' THEN 'Tồn kho đầu kỳ'
        WHEN '5910' THEN 'Xuất khẩu'
        WHEN '5023' THEN 'Chế biến'
        WHEN '5610' THEN 'Nhập khẩu'
        WHEN '5071' THEN 'Biến động tồn kho'
        WHEN '5520' THEN 'Thức ăn chăn nuôi'
        WHEN '5525' THEN 'Hạt giống'
        WHEN '5016' THEN 'Hao hụt sau thu hoạch'
        WHEN '5165' THEN 'Sử dụng khác'
        WHEN '5166' THEN 'Sai số thống kê'
        ELSE t.source_metric_id
    END AS metric_vi,
    t.gold_unit AS unit,
    CAST(f.value AS DOUBLE) AS value_t,
    TRUE AS observation_present,
    t.aggregation_rule
FROM {gold}.fact_fao_sua_observation f
JOIN {gold}.dim_observation_type t
    ON f.observation_type_key = t.observation_type_key
JOIN {gold}.dim_source_geography g
    ON f.geography_key = g.geography_key
JOIN {gold}.dim_source_product p
    ON f.product_key = p.product_key
WHERE g.identity_namespace = 'faostat_m49'
  AND g.source_identity = '704'
  AND p.identity_namespace = 'faostat_cpc'
  AND p.source_identity = '23161.02'"""

    views["v_usda_psd"] = f"""CREATE TABLE {ns}.v_usda_psd WITH (format = 'PARQUET') AS
SELECT
    CAST(f.market_year AS INTEGER) AS market_year,
    f.crop_year,
    f.geography_key,
    g.source_identity AS country,
    f.product_key,
    p.source_identity AS product,
    t.source_metric_id AS attribute,
    CASE t.source_metric_id
        WHEN 'Production' THEN 'Sản xuất'
        WHEN 'Domestic Consumption' THEN 'Tiêu dùng nội địa'
        WHEN 'Exports' THEN 'Xuất khẩu'
        WHEN 'Imports' THEN 'Nhập khẩu'
        WHEN 'Ending Stocks' THEN 'Tồn kho cuối kỳ'
        WHEN 'Beginning Stocks' THEN 'Tồn kho đầu kỳ'
        WHEN 'Total Supply' THEN 'Tổng cung'
        WHEN 'Total Distribution' THEN 'Tổng phân phối'
        WHEN 'Rough Production' THEN 'Sản lượng lúa nguyên liệu'
        WHEN 'Area Harvested' THEN 'Diện tích thu hoạch'
        WHEN 'Yield' THEN 'Năng suất'
        WHEN 'Milling Rate (.9999)' THEN 'Tỷ lệ xay xát'
        WHEN 'TY Exports' THEN 'Xuất khẩu (năm TM)'
        WHEN 'TY Imports' THEN 'Nhập khẩu (năm TM)'
        WHEN 'TY Imp. from U.S.' THEN 'Nhập khẩu từ Mỹ (năm TM)'
        ELSE t.source_metric_id
    END AS attribute_vi,
    t.gold_unit AS unit,
    CAST(f.value AS DOUBLE) AS value,
    TRUE AS observation_present,
    t.aggregation_rule
FROM {gold}.fact_usda_psd_observation f
JOIN {gold}.dim_observation_type t
    ON f.observation_type_key = t.observation_type_key
JOIN {gold}.dim_source_geography g
    ON f.geography_key = g.geography_key
JOIN {gold}.dim_source_product p
    ON f.product_key = p.product_key
WHERE g.identity_namespace = 'usda_psd_country'
  AND g.source_identity = 'Vietnam'
  AND p.identity_namespace = 'usda_psd'
  AND p.source_identity = 'Rice, Milled'"""

    views["v_wb_benchmark"] = f"""CREATE TABLE {ns}.v_wb_benchmark WITH (format = 'PARQUET') AS
WITH target_series AS (
    SELECT
        s.price_series_key AS series_key,
        json_extract_scalar(s.series_identity_json, '$[0]') AS series_code,
        s.unit
    FROM {gold}.dim_price_series s
    JOIN {gold}.dim_source_system sys
        ON s.source_system_key = sys.source_system_key
    WHERE sys.source_id = 'worldbank_pinksheet'
      AND (
          json_extract_scalar(s.series_identity_json, '$[0]') LIKE 'rice_%'
          OR json_extract_scalar(s.series_identity_json, '$[0]') IN (
              'urea_ee_bulk','crude_oil_brent','crude_oil_avg','dap','tsp','potassium_chloride'
          )
      )
),
spine AS (
    SELECT
        m.month_start AS month_date,
        CAST(m.year_key AS INTEGER) AS year,
        CAST(m.month_key AS INTEGER) AS month_key,
        ts.series_key,
        ts.series_code,
        ts.unit,
        CAST(f.value AS DOUBLE) AS price_usd_t,
        (f.price_series_key IS NOT NULL) AS observation_present,
        (f.value IS NOT NULL) AS numeric_present
    FROM {gold}.dim_month m
    CROSS JOIN target_series ts
    LEFT JOIN {gold}.fact_price_monthly f
        ON f.month_key = m.month_key
       AND f.price_series_key = ts.series_key
    WHERE m.month_key BETWEEN 200001 AND 202512
),
with_lag AS (
    SELECT
        *,
        LAG(price_usd_t) OVER (PARTITION BY series_key ORDER BY month_key) AS prev_price
    FROM spine
),
with_ret AS (
    SELECT
        *,
        CASE WHEN price_usd_t > 0 AND prev_price > 0 THEN ln(price_usd_t / prev_price) END AS log_ret
    FROM with_lag
)
SELECT
    month_date,
    year,
    month_key,
    series_key,
    series_code,
    CASE series_code
        WHEN 'rice_thai_5' THEN 'Gạo Thái 5% tấm'
        WHEN 'rice_viet_namese_5' THEN 'Gạo Việt Nam 5% tấm'
        WHEN 'rice_thai_25' THEN 'Gạo Thái 25% tấm'
        WHEN 'rice_thai_a_1' THEN 'Gạo Thái A1 đặc biệt'
        WHEN 'rice_thai_5_2' THEN 'Gạo Thái 5% (chuỗi phụ)'
        WHEN 'urea_ee_bulk' THEN 'Phân urê (Urea)'
        WHEN 'dap' THEN 'Phân DAP'
        WHEN 'tsp' THEN 'Phân TSP'
        WHEN 'potassium_chloride' THEN 'Phân Kali (KCl)'
        WHEN 'crude_oil_brent' THEN 'Dầu thô Brent'
        WHEN 'crude_oil_avg' THEN 'Dầu thô bình quân'
        ELSE series_code
    END AS series_name_vi,
    CASE WHEN series_code LIKE 'rice_%' THEN 'Gạo chuẩn quốc tế' ELSE 'Vật tư & Năng lượng' END AS series_group,
    unit,
    price_usd_t,
    observation_present,
    numeric_present,
    (prev_price IS NOT NULL) AS previous_month_numeric,
    CASE WHEN price_usd_t IS NOT NULL AND prev_price > 0 THEN (price_usd_t / prev_price - 1.0) * 100.0 END AS monthly_change_pct,
    CASE
        WHEN count(log_ret) OVER (
            PARTITION BY series_key ORDER BY month_key ROWS BETWEEN 11 PRECEDING AND CURRENT ROW
        ) = 12
        THEN stddev_samp(log_ret) OVER (
            PARTITION BY series_key ORDER BY month_key ROWS BETWEEN 11 PRECEDING AND CURRENT ROW
        ) * 100.0
    END AS volatility_12m_pct
FROM with_ret"""

    views["v_usda_price_reference"] = f"""CREATE TABLE {ns}.v_usda_price_reference WITH (format = 'PARQUET') AS
SELECT
    CAST(f.reference_year AS INTEGER) AS reference_year,
    f.reference_period,
    f.price_series_key AS series_key,
    json_extract_scalar(s.series_identity_json, '$[0]') AS location,
    CASE json_extract_scalar(s.series_identity_json, '$[0]')
        WHEN 'INDIA' THEN 'Ấn Độ'
        WHEN 'PAKISTAN' THEN 'Pakistan'
        WHEN 'THAILAND' THEN 'Thái Lan'
        WHEN 'VIETNAM' THEN 'Việt Nam'
        ELSE json_extract_scalar(s.series_identity_json, '$[0]')
    END AS location_vi,
    json_extract_scalar(s.series_identity_json, '$[1]') AS commodity_class,
    CASE json_extract_scalar(s.series_identity_json, '$[1]')
        WHEN '100-PERCENT GRADE B' THEN 'Gạo 100% loại B'
        WHEN '5-PERCENT BROKEN' THEN 'Gạo 5% tấm'
        WHEN '5-PERCENT PARBOILED' THEN 'Gạo 5% đồ'
        WHEN 'FRAGRANT WHITE RICE' THEN 'Gạo thơm hạt dài'
        ELSE json_extract_scalar(s.series_identity_json, '$[1]')
    END AS commodity_class_vi,
    json_extract_scalar(s.series_identity_json, '$[2]') AS statistic_type,
    s.unit,
    CAST(f.value AS DOUBLE) AS price_usd_t,
    TRUE AS observation_present,
    (f.value IS NOT NULL) AS numeric_present
FROM {gold}.fact_usda_price_reference f
JOIN {gold}.dim_price_series s
    ON f.price_series_key = s.price_series_key
JOIN {gold}.dim_source_system sys
    ON s.source_system_key = sys.source_system_key
WHERE sys.source_id = 'usda_rice_yearbook'"""

    views["v_vn_quote"] = f"""CREATE TABLE {ns}.v_vn_quote WITH (format = 'PARQUET') AS
SELECT
    d.full_date AS date,
    CAST(year(d.full_date) AS INTEGER) AS year,
    f.price_series_key AS series_key,
    json_extract_scalar(s.series_identity_json, '$[0]') AS market,
    json_extract_scalar(s.series_identity_json, '$[1]') AS commodity,
    json_extract_scalar(s.series_identity_json, '$[2]') AS price_type,
    json_extract_scalar(s.series_identity_json, '$[3]') AS unit,
    json_extract_scalar(s.series_identity_json, '$[4]') AS currency,
    json_extract_scalar(s.series_identity_json, '$[5]') AS information_source,
    CAST(f.value AS DOUBLE) AS price_vnd_kg,
    TRUE AS observation_present,
    (f.value IS NOT NULL) AS numeric_present,
    CAST(date_diff('day', LAG(d.full_date) OVER (PARTITION BY f.price_series_key ORDER BY d.full_date), d.full_date) AS INTEGER) AS days_since_previous_quote,
    json_extract_scalar(s.series_identity_json, '$[1]') || ' · ' || json_extract_scalar(s.series_identity_json, '$[2]') AS series_label
FROM {gold}.fact_vn_market_quote_daily f
JOIN {gold}.dim_date d
    ON f.date_key = d.date_key
JOIN {gold}.dim_price_series s
    ON f.price_series_key = s.price_series_key
JOIN {gold}.dim_source_system sys
    ON s.source_system_key = sys.source_system_key
WHERE sys.source_id = 'thitruongnongsan'"""

    views["v_trade_vn_bilateral"] = f"""CREATE TABLE {ns}.v_trade_vn_bilateral WITH (format = 'PARQUET') AS
WITH base AS (
    SELECT
        CAST(f.year_key AS INTEGER) AS year,
        f.reporter_geography_key AS reporter_key,
        rep.source_identity AS reporter_code,
        f.partner_geography_key AS partner_key,
        par.source_identity AS partner_code,
        {partner_label} AS partner_name,
        f.product_key,
        p.source_identity AS product_code,
        MAX(CASE WHEN t.source_metric_id = '5910' THEN CAST(f.value AS DOUBLE) END) AS exp_qty,
        MAX(CASE WHEN t.source_metric_id = '5922' THEN CAST(f.value AS DOUBLE) END) AS exp_val,
        count_if(t.source_metric_id = '5910') > 0 AS exp_qty_present,
        count_if(t.source_metric_id = '5922') > 0 AS exp_val_present,
        MAX(CASE WHEN t.source_metric_id = '5610' THEN CAST(f.value AS DOUBLE) END) AS imp_qty,
        MAX(CASE WHEN t.source_metric_id = '5622' THEN CAST(f.value AS DOUBLE) END) AS imp_val,
        count_if(t.source_metric_id = '5610') > 0 AS imp_qty_present,
        count_if(t.source_metric_id = '5622') > 0 AS imp_val_present
    FROM {gold}.fact_fao_trade_observation f
    JOIN {gold}.dim_observation_type t
        ON f.observation_type_key = t.observation_type_key
    JOIN {gold}.dim_source_geography rep
        ON f.reporter_geography_key = rep.geography_key
    JOIN {gold}.dim_source_geography par
        ON f.partner_geography_key = par.geography_key
    JOIN {gold}.dim_source_product p
        ON f.product_key = p.product_key
    WHERE rep.identity_namespace = 'faostat_m49'
      AND rep.source_identity = '704'
      AND p.identity_namespace = 'faostat_cpc'
      AND p.source_identity = '23161.02'
    GROUP BY
        f.year_key,
        f.reporter_geography_key,
        rep.source_identity,
        f.partner_geography_key,
        par.source_identity,
        {partner_label},
        f.product_key,
        p.source_identity
),
unpivoted AS (
    SELECT
        year, reporter_key, reporter_code, partner_key, partner_code, partner_name,
        product_key, product_code,
        'export' AS direction,
        'Xuất khẩu' AS direction_vi,
        exp_qty AS quantity_t,
        exp_val AS value_usd,
        exp_qty_present AS quantity_present,
        exp_val_present AS value_present
    FROM base
    WHERE exp_qty_present OR exp_val_present
    UNION ALL
    SELECT
        year, reporter_key, reporter_code, partner_key, partner_code, partner_name,
        product_key, product_code,
        'import' AS direction,
        'Nhập khẩu' AS direction_vi,
        imp_qty AS quantity_t,
        imp_val AS value_usd,
        imp_qty_present AS quantity_present,
        imp_val_present AS value_present
    FROM base
    WHERE imp_qty_present OR imp_val_present
)
SELECT
    year,
    reporter_key,
    reporter_code,
    partner_key,
    partner_code,
    partner_name,
    COALESCE({_partner_vi_case('partner_code')}, partner_name) AS partner_name_vi,
    product_key,
    product_code,
    direction,
    direction_vi,
    partner_code IN ('156','458','608','360','384','288','702') AS is_core_7_partners,
    quantity_t,
    value_usd,
    CASE WHEN quantity_t > 0 AND value_usd IS NOT NULL THEN value_usd / quantity_t END AS unit_value_usd_t,
    quantity_present,
    value_present,
    (quantity_t IS NOT NULL AND quantity_t > 0) AS denominator_valid,
    CASE WHEN quantity_t IS NOT NULL AND quantity_t > 0 AND value_usd IS NOT NULL THEN quantity_t END AS paired_quantity_t,
    CASE WHEN quantity_t IS NOT NULL AND quantity_t > 0 AND value_usd IS NOT NULL THEN value_usd END AS paired_value_usd
FROM unpivoted"""

    return views


def _sql_literal(value, dtype: str) -> str:
    if value is None or value == "":
        return "NULL"
    if dtype == "INTEGER":
        return str(int(float(str(value))))
    if dtype == "DOUBLE":
        num = float(value)
        if not math.isfinite(num):
            return "NULL"
        return repr(num)
    if dtype == "BOOLEAN":
        return "TRUE" if str(value).strip().lower() in ("true", "1", "yes") else "FALSE"
    if dtype == "DATE":
        raw = str(value).strip()
        if len(raw) == 6 and raw.isdigit():
            raw = f"{raw[:4]}-{raw[4:6]}-01"
        return f"DATE '{raw}'"
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


def _month_key_to_iso(mk: str | int) -> str:
    s = str(int(float(str(mk))))
    return f"{s[:4]}-{s[4:6]}-01"


def _read_csv_rows(path: Path) -> list[dict[str, str]]:
    if not path.is_file():
        return []
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def _insert_table_rows(
    table_name: str,
    columns: list[tuple[str, str]],
    rows: list[tuple],
    trino_url: str | None = None,
) -> int:
    fq = f"iceberg.{SERVING_SCHEMA}.{table_name}"
    col_ddl = ", ".join(f"{name} {dtype}" for name, dtype in columns)
    trino_execute(f"DROP TABLE IF EXISTS {fq}", trino_url=trino_url)
    trino_execute(f"CREATE TABLE {fq} ({col_ddl}) WITH (format = 'PARQUET')", trino_url=trino_url)
    if not rows:
        return 0
    col_names = ", ".join(name for name, _ in columns)
    col_types = [dtype for _, dtype in columns]
    for i in range(0, len(rows), INSERT_BATCH_SIZE):
        chunk = rows[i : i + INSERT_BATCH_SIZE]
        values_sql = ", ".join(
            "(" + ", ".join(_sql_literal(v, t) for v, t in zip(r, col_types)) + ")"
            for r in chunk
        )
        trino_execute(f"INSERT INTO {fq} ({col_names}) VALUES {values_sql}", trino_url=trino_url)
    return len(rows)


def build_forecast_table_specs(forecast_dir: Path | str | None = None) -> list[tuple[str, list[tuple[str, str]], list[tuple]]]:
    """Load forecast CSV artifacts and prepare typed schemas + rows for 6 Iceberg tables."""
    root = Path(forecast_dir) if forecast_dir is not None else DEFAULT_FORECAST_DIR
    mh_dir = root / "multi_horizon"

    specs: list[tuple[str, list[tuple[str, str]], list[tuple]]] = []

    # 1. forecast_predictions_1step
    rows_1p = []
    for r in _read_csv_rows(root / "forecast_predictions.csv"):
        m = r["model_name"]
        rows_1p.append((
            r["month_key"], _month_key_to_iso(r["month_key"]), m,
            MODEL_LABELS_VI.get(m, m), r["split"],
            r.get("actual_usd_t"), r.get("predicted_usd_t"),
            r.get("error_usd_t"), r.get("abs_pct_error"),
        ))
    specs.append((
        "forecast_predictions_1step",
        [
            ("month_key", "INTEGER"), ("month_date", "DATE"),
            ("model_name", "VARCHAR"), ("model_label_vi", "VARCHAR"), ("split", "VARCHAR"),
            ("actual_usd_t", "DOUBLE"), ("predicted_usd_t", "DOUBLE"),
            ("error_usd_t", "DOUBLE"), ("abs_pct_error", "DOUBLE"),
        ],
        rows_1p,
    ))

    # 2. forecast_metrics_1step
    rows_1m = []
    for r in _read_csv_rows(root / "forecast_metrics.csv"):
        m, ep = r["model_name"], r["eval_period"]
        rows_1m.append((
            m, MODEL_LABELS_VI.get(m, m), ep, EVAL_PERIOD_LABELS_VI.get(ep, ep),
            r.get("n_months"), r.get("mae"), r.get("rmse"), r.get("mape"),
        ))
    specs.append((
        "forecast_metrics_1step",
        [
            ("model_name", "VARCHAR"), ("model_label_vi", "VARCHAR"),
            ("eval_period", "VARCHAR"), ("eval_period_vi", "VARCHAR"),
            ("n_months", "INTEGER"), ("mae", "DOUBLE"), ("rmse", "DOUBLE"), ("mape", "DOUBLE"),
        ],
        rows_1m,
    ))

    # 3. forecast_multi_horizon_predictions
    rows_mhp = []
    for strategy, filename in (
        ("direct", "multi_horizon_predictions.csv"),
        ("recursive", "multi_horizon_recursive_predictions.csv"),
    ):
        for r in _read_csv_rows(mh_dir / filename):
            m = r["model_name"]
            rows_mhp.append((
                strategy, STRATEGY_LABELS_VI[strategy], r.get("horizon"),
                r.get("origin_month_key"), r["month_key"], _month_key_to_iso(r["month_key"]),
                m, MODEL_LABELS_VI.get(m, m), r.get("split"),
                r.get("actual_usd_t"), r.get("predicted_usd_t"),
                r.get("lower_95"), r.get("upper_95"),
                r.get("error_usd_t"), r.get("abs_pct_error"),
            ))
    specs.append((
        "forecast_multi_horizon_predictions",
        [
            ("strategy", "VARCHAR"), ("strategy_vi", "VARCHAR"), ("horizon", "INTEGER"),
            ("origin_month_key", "INTEGER"), ("month_key", "INTEGER"), ("month_date", "DATE"),
            ("model_name", "VARCHAR"), ("model_label_vi", "VARCHAR"), ("split", "VARCHAR"),
            ("actual_usd_t", "DOUBLE"), ("predicted_usd_t", "DOUBLE"),
            ("lower_95", "DOUBLE"), ("upper_95", "DOUBLE"),
            ("error_usd_t", "DOUBLE"), ("abs_pct_error", "DOUBLE"),
        ],
        rows_mhp,
    ))

    # 4. forecast_multi_horizon_metrics
    rows_mhm = []
    for strategy, filename in (
        ("direct", "multi_horizon_metrics.csv"),
        ("recursive", "multi_horizon_recursive_metrics.csv"),
    ):
        for r in _read_csv_rows(mh_dir / filename):
            m, ep = r["model_name"], r["eval_period"]
            rows_mhm.append((
                strategy, STRATEGY_LABELS_VI[strategy], r.get("horizon"),
                m, MODEL_LABELS_VI.get(m, m), ep, EVAL_PERIOD_LABELS_VI.get(ep, ep),
                r.get("n_months"), r.get("mae"), r.get("rmse"), r.get("mape"),
                r.get("smape"), r.get("mase_vs_naive_h"),
            ))
    specs.append((
        "forecast_multi_horizon_metrics",
        [
            ("strategy", "VARCHAR"), ("strategy_vi", "VARCHAR"), ("horizon", "INTEGER"),
            ("model_name", "VARCHAR"), ("model_label_vi", "VARCHAR"),
            ("eval_period", "VARCHAR"), ("eval_period_vi", "VARCHAR"),
            ("n_months", "INTEGER"), ("mae", "DOUBLE"), ("rmse", "DOUBLE"),
            ("mape", "DOUBLE"), ("smape", "DOUBLE"), ("mase_vs_naive_h", "DOUBLE"),
        ],
        rows_mhm,
    ))

    # 5. forecast_future_2026
    rows_f26 = []
    for strategy, filename in (
        ("direct", "future_forecast_2026_h1_h6.csv"),
        ("recursive", "future_forecast_2026_recursive_h1_h6.csv"),
    ):
        for r in _read_csv_rows(mh_dir / filename):
            m = r["model_name"]
            rows_f26.append((
                strategy, STRATEGY_LABELS_VI[strategy], r.get("horizon"),
                r.get("origin_month_key"), r["month_key"],
                r.get("month_start") or _month_key_to_iso(r["month_key"]),
                m, MODEL_LABELS_VI.get(m, m),
                r.get("predicted_usd_t"), r.get("lower_95"), r.get("upper_95"),
                r.get("pi_method"),
            ))
    specs.append((
        "forecast_future_2026",
        [
            ("strategy", "VARCHAR"), ("strategy_vi", "VARCHAR"), ("horizon", "INTEGER"),
            ("origin_month_key", "INTEGER"), ("month_key", "INTEGER"), ("month_date", "DATE"),
            ("model_name", "VARCHAR"), ("model_label_vi", "VARCHAR"),
            ("predicted_usd_t", "DOUBLE"), ("lower_95", "DOUBLE"), ("upper_95", "DOUBLE"),
            ("pi_method", "VARCHAR"),
        ],
        rows_f26,
    ))

    # 6. forecast_direct_vs_recursive
    rows_dvr = []
    for r in _read_csv_rows(mh_dir / "direct_vs_recursive_comparison.csv"):
        m, ep = r["model_name"], r["eval_period"]
        rows_dvr.append((
            r.get("horizon"), m, MODEL_LABELS_VI.get(m, m),
            ep, EVAL_PERIOD_LABELS_VI.get(ep, ep), r.get("n_months"),
            r.get("direct_mae"), r.get("recursive_mae"),
            r.get("delta_mae_rec_minus_dir"), r.get("pct_diff_mae"),
            r.get("direct_rmse"), r.get("recursive_rmse"),
            r.get("direct_mape"), r.get("recursive_mape"),
            r.get("direct_mase"), r.get("recursive_mase"),
            r.get("winner"),
        ))
    specs.append((
        "forecast_direct_vs_recursive",
        [
            ("horizon", "INTEGER"), ("model_name", "VARCHAR"), ("model_label_vi", "VARCHAR"),
            ("eval_period", "VARCHAR"), ("eval_period_vi", "VARCHAR"), ("n_months", "INTEGER"),
            ("direct_mae", "DOUBLE"), ("recursive_mae", "DOUBLE"),
            ("delta_mae_rec_minus_dir", "DOUBLE"), ("pct_diff_mae", "DOUBLE"),
            ("direct_rmse", "DOUBLE"), ("recursive_rmse", "DOUBLE"),
            ("direct_mape", "DOUBLE"), ("recursive_mape", "DOUBLE"),
            ("direct_mase", "DOUBLE"), ("recursive_mase", "DOUBLE"),
            ("winner", "VARCHAR"),
        ],
        rows_dvr,
    ))

    return specs


def sync_views(trino_url: str | None = None) -> list[str]:
    """Create schema `iceberg.bi_serving` (if missing) and materialize all 11 serving Iceberg tables."""
    trino_execute(f"CREATE SCHEMA IF NOT EXISTS iceberg.{SERVING_SCHEMA}", trino_url=trino_url)
    created: list[str] = []
    for name, ddl in view_definitions().items():
        trino_execute(f"DROP TABLE IF EXISTS iceberg.{SERVING_SCHEMA}.{name}", trino_url=trino_url)
        trino_execute(ddl, trino_url=trino_url)
        created.append(name)
    return created


def sync_forecast_tables(
    forecast_dir: Path | str | None = None,
    trino_url: str | None = None,
) -> dict[str, int]:
    """Create schema `iceberg.bi_serving` (if missing) and load 6 Iceberg forecast tables."""
    trino_execute(f"CREATE SCHEMA IF NOT EXISTS iceberg.{SERVING_SCHEMA}", trino_url=trino_url)
    counts: dict[str, int] = {}
    for table_name, columns, rows in build_forecast_table_specs(forecast_dir):
        counts[table_name] = _insert_table_rows(table_name, columns, rows, trino_url=trino_url)
    return counts


def verify_bi_serving(trino_url: str | None = None) -> dict[str, int]:
    """Run `SELECT count(*)` across all 11 views and 6 Iceberg tables."""
    counts: dict[str, int] = {}
    for name in (*VIEW_NAMES, *FORECAST_TABLE_NAMES):
        res = trino_execute(f"SELECT count(*) FROM iceberg.{SERVING_SCHEMA}.{name}", trino_url=trino_url)
        counts[name] = int(res["rows"][0][0])
    return counts


def sync_all(
    forecast_dir: Path | str | None = None,
    trino_url: str | None = None,
    views: bool = True,
    forecasts: bool = True,
    verify: bool = True,
) -> dict:
    """Orchestrate syncing views, forecast Iceberg tables, and optional count verification."""
    result: dict = {"schema": f"iceberg.{SERVING_SCHEMA}", "views": [], "forecast_tables": {}, "verified_counts": {}}
    if views:
        result["views"] = sync_views(trino_url=trino_url)
    if forecasts:
        result["forecast_tables"] = sync_forecast_tables(forecast_dir=forecast_dir, trino_url=trino_url)
    if verify:
        result["verified_counts"] = verify_bi_serving(trino_url=trino_url)
    return result
