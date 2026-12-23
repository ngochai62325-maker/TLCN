"""Deterministic builder for Power BI v2 (`M_v2` + `R_v2` + Theme) over Trino `iceberg.bi_serving`.

Generates:
1. Modern Agri-Tech theme (`powerbi/theme.json` & `TLCN.json`): Emerald Teal (#0F6B5E)
   + Harvest Gold (#D97706) + Dark Emerald sidebar (#0B3D36).
2. Semantic model `powerbi/M_v2`:
   - `expressions.tmdl`: `TrinoBaseUrl` + `fnQueryTrino` (Trino REST API `/v1/statement`).
   - 17 Trino-backed tables (12 migrated + 5 new: `NSOProvincial`, `ForecastMultiHorizon`,
     `ForecastMultiHorizonMetrics`, `ForecastFuture2026`, `ForecastDirectVsRecursive`).
   - 3 Field Parameter tables (`ParamVNMetric`, `ParamFAOMetric`, `ParamTradeMetric`)
     with `ParameterMetadata = {"version":3,"kind":2}` and `NAMEOF(...)`.
   - `KeyMeasures.tmdl`: preserves every existing measure, upgrades KPI Reference Labels,
     and adds V2 measures covering 100% of Hải's 19 questions (VN01–05, FAO01–03,
     SUA01–02, PSD01–02, PR01–03, TR01–04) plus 63-province & 2026 multi-horizon forecasts.
3. Enhanced Report `powerbi/R_v2`:
   - Strict integer pixel grid (1280×720): 168px dark emerald left sidebar with vertical
     `pageNavigator`, 16px margins, 12px gutters, 4 equal 261×84 KPI cards with left Accent Bar.
   - 6 main pages (`p01`–`p06`) + hidden Drill-through page (`p07` for 63 provinces).
   - 8 PBIR bookmarks (`suppressData: true`) wired to crisp segmented pill toggle buttons.
"""
from __future__ import annotations

import json
from pathlib import Path
import re
import shutil
import uuid

ROOT = Path(__file__).resolve().parents[1]
POWERBI_DIR = ROOT / "powerbi"
M_DEF = POWERBI_DIR / "M_v2" / "definition"
R_DEF = POWERBI_DIR / "R_v2" / "definition"

SCHEMA_PAGE = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.0.0/schema.json"
SCHEMA_PAGES_META = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.1.0/schema.json"
SCHEMA_VISUAL = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.16.0/schema.json"
SCHEMA_BOOKMARKS_META = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/bookmarksMetadata/1.0.0/schema.json"
SCHEMA_BOOKMARK = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/bookmark/2.3.0/schema.json"

# Palette — Modern Agri-Tech (Emerald Teal + Harvest Gold)
SIDEBAR_BG = "#0B3D36"
SIDEBAR_HOVER = "#134E45"
TEAL = "#0F6B5E"
TEAL_DARK = "#0A4A41"
GOLD = "#D97706"
GOLD_LIGHT = "#F59E0B"
BLUE = "#2563EB"
SLATE_TEXT = "#0F172A"
MUTED_TEXT = "#64748B"
CANVAS_BG = "#F4F7F9"
CARD_BG = "#FFFFFF"
BORDER = "#E2E8F0"
GRIDLINE = "#EDF2F7"
GOOD = "#16A34A"
BAD = "#DC2626"
NEUTRAL_BAR = "#CBD5E1"
MINT_TEXT = "#A7F3D0"

# Strict Integer Pixel Grid (1280×720)
SB_W = 168
CX = 184          # Content start x (168 + 16px margin)
CW = 1080         # Content total width (1280 - 184 - 16px margin)
GAP = 12
KPI_W = 261       # 4 * 261 + 3 * 12 = 1080 exact!
KPI_H = 84
KPI_Y = 74
HDR_Y = 12
HDR_H = 52
CTRL_Y = 168
CTRL_H = 34
ROW1_Y = 210
ROW1_H = 246
ROW2_Y = 468
ROW2_H = 236      # 468 + 236 = 704 (16px bottom margin exact!)


def _tag(seed: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"tlcn-bi-v3/{seed}"))


def _lit(val: str) -> dict:
    return {"expr": {"Literal": {"Value": val}}}


def _color(hex_str: str) -> dict:
    return {"solid": {"color": _lit(f"'{hex_str}'")}}


def _col_field(entity: str, prop: str) -> dict:
    return {"Column": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}}


def _meas_field(entity: str, prop: str) -> dict:
    return {"Measure": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}}


def _write_json(path: Path, obj: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


# =============================================================================
# 1. THEME (Agri-Tech Emerald Teal + Harvest Gold)
# =============================================================================

def build_theme() -> dict:
    return {
        "name": "TLCN Emerald Gold",
        "dataColors": [
            TEAL,
            GOLD,
            BLUE,
            "#64748B",
            "#14B8A6",
            "#8B5CF6",
            BAD,
            "#0EA5E9",
        ],
        "foreground": SLATE_TEXT,
        "foregroundNeutralSecondary": "#475569",
        "foregroundNeutralTertiary": MUTED_TEXT,
        "background": CARD_BG,
        "backgroundLight": "#F8FAFC",
        "backgroundNeutral": BORDER,
        "tableAccent": TEAL,
        "shapeStroke": BORDER,
        "good": GOOD,
        "neutral": GOLD,
        "bad": BAD,
        "textClasses": {
            "largeTitle": {"fontSize": 16, "fontFace": "Segoe UI Semibold", "color": SLATE_TEXT},
            "title": {"fontSize": 10.5, "fontFace": "Segoe UI Semibold", "color": SLATE_TEXT},
            "header": {"fontSize": 10, "fontFace": "Segoe UI Semibold", "color": SLATE_TEXT},
            "callout": {"fontSize": 17, "fontFace": "Segoe UI Semibold", "color": SLATE_TEXT},
            "label": {"fontSize": 8.5, "fontFace": "Segoe UI", "color": MUTED_TEXT},
        },
        "visualStyles": {
            "page": {
                "*": {
                    "outspace": [{"color": _color("#E2E8F0")}],
                    "background": [{"color": _color(CANVAS_BG), "transparency": 0}],
                }
            },
            "*": {
                "*": {
                    "background": [{"show": True, "color": _color(CARD_BG), "transparency": 0}],
                    "border": [{"show": True, "width": 1, "radius": 8, "color": _color(BORDER)}],
                    "dropShadow": [{
                        "show": True, "color": _color(SLATE_TEXT), "preset": "Custom",
                        "angle": 90, "shadowDistance": 1, "shadowBlur": 6, "shadowSpread": 0, "transparency": 96,
                    }],
                    "padding": [{"top": 8, "bottom": 8, "left": 12, "right": 12}],
                    "title": [{
                        "show": True, "fontFamily": "Segoe UI Semibold", "fontSize": 10.5,
                        "fontColor": _color(SLATE_TEXT), "titleWrap": True,
                    }],
                    "subTitle": [{
                        "show": True, "fontFamily": "Segoe UI", "fontSize": 8,
                        "fontColor": _color(MUTED_TEXT), "titleWrap": True,
                    }],
                    "categoryAxis": [{
                        "showAxisTitle": False, "gridlineStyle": "dotted",
                        "gridlineColor": _color(GRIDLINE), "fontSize": 8.5,
                        "labelColor": _color("#475569"), "concatenateLabels": False,
                    }],
                    "valueAxis": [{
                        "showAxisTitle": False, "gridlineStyle": "dotted",
                        "gridlineColor": _color(GRIDLINE), "fontSize": 8.5,
                        "labelColor": _color("#475569"),
                    }],
                    "legend": [{"show": True, "position": "Top", "showTitle": False, "fontSize": 8.5}],
                    "lineStyles": [{"strokeWidth": 2.2}],
                    "visualHeader": [{"show": True, "foreground": _color("#475569"), "background": _color(CARD_BG), "border": _color(BORDER), "transparency": 10}],
                    "outspacePane": [{"backgroundColor": _color(CARD_BG), "foregroundColor": _color(SLATE_TEXT), "borderColor": _color("#CBD5E1"), "border": True}],
                    "filterCard": [
                        {"$id": "Applied", "backgroundColor": _color("#ECFDF5"), "foregroundColor": _color(SLATE_TEXT), "borderColor": _color(TEAL), "border": True},
                        {"$id": "Available", "backgroundColor": _color(CARD_BG), "foregroundColor": _color(SLATE_TEXT), "borderColor": _color(BORDER), "border": True},
                    ],
                }
            },
            "textbox": {"*": {"background": [{"show": False}], "border": [{"show": False}], "dropShadow": [{"show": False}], "visualHeader": [{"show": False}], "title": [{"show": False}], "padding": [{"top": 0, "bottom": 0, "left": 0, "right": 0}]}},
            "shape": {"*": {"background": [{"show": False}], "border": [{"show": False}], "dropShadow": [{"show": False}], "visualHeader": [{"show": False}], "title": [{"show": False}], "padding": [{"top": 0, "bottom": 0, "left": 0, "right": 0}]}},
            "pageNavigator": {
                "*": {
                    "background": [{"show": False}],
                    "border": [{"show": False}],
                    "dropShadow": [{"show": False}],
                    "visualHeader": [{"show": False}],
                    "title": [{"show": False}],
                    "padding": [{"top": 0, "bottom": 0, "left": 0, "right": 0}],
                    "shape": [{"$id": "default", "tileShape": "rectangle", "roundEdge": 6}],
                    "layout": [{"orientation": 0, "cellPadding": 6}],
                    "outline": [
                        {"show": False},
                        {"$id": "default", "show": False},
                        {"$id": "hover", "show": False},
                        {"$id": "selected", "show": True, "lineColor": _color(GOLD_LIGHT), "weight": 1},
                    ],
                    "fill": [
                        {"show": True},
                        {"$id": "default", "fillColor": _color(SIDEBAR_BG), "transparency": 100},
                        {"$id": "hover", "fillColor": _color(SIDEBAR_HOVER), "transparency": 0},
                        {"$id": "press", "fillColor": _color(TEAL_DARK), "transparency": 0},
                        {"$id": "selected", "fillColor": _color(TEAL), "transparency": 0},
                    ],
                    "text": [
                        {"$id": "default", "fontColor": _color("#D1FAE5"), "fontSize": 9.5, "fontFamily": "Segoe UI", "horizontalAlignment": "left", "leftMargin": 10, "rightMargin": 8, "topMargin": 6, "bottomMargin": 6},
                        {"$id": "hover", "fontColor": _color("#FFFFFF"), "fontSize": 9.5, "fontFamily": "Segoe UI Semibold", "horizontalAlignment": "left"},
                        {"$id": "selected", "fontColor": _color("#FFFFFF"), "fontSize": 9.5, "fontFamily": "Segoe UI Semibold", "horizontalAlignment": "left"},
                    ],
                }
            },
            "slicer": {
                "*": {
                    "visualHeader": [{"show": False}],
                    "border": [{"show": True, "width": 1, "radius": 8, "color": _color(BORDER)}],
                    "dropShadow": [{"show": False}],
                    "items": [{"fontFamily": "Segoe UI", "textSize": 9, "fontColor": _color(SLATE_TEXT), "background": _color(CARD_BG), "padding": 2}],
                    "title": [{"show": True, "fontFamily": "Segoe UI Semibold", "fontSize": 8, "fontColor": _color(MUTED_TEXT), "titleWrap": False}],
                    "padding": [{"top": 2, "bottom": 3, "left": 8, "right": 8}],
                }
            },
            "cardVisual": {
                "*": {
                    "background": [{"show": True, "color": _color(CARD_BG), "transparency": 0}],
                    "border": [{"show": True, "width": 1, "radius": 8, "color": _color(BORDER)}],
                    "dropShadow": [{"show": True, "color": _color(SLATE_TEXT), "preset": "Custom", "angle": 90, "shadowDistance": 1, "shadowBlur": 6, "shadowSpread": 0, "transparency": 96}],
                    "visualHeader": [{"show": False}],
                    "title": [{"show": False}],
                    "layout": [{"alignment": "middle", "cellPadding": 0, "maxTiles": 1, "calloutSize": 70, "backgroundShow": False, "paddingIndividual": False, "paddingUniform": 0}],
                    "fillCustom": [{"$id": "default", "show": False}],
                    "outline": [{"$id": "default", "show": False}],
                    "shadowCustom": [{"$id": "default", "show": False}],
                    "divider": [{"$id": "default", "show": False}],
                    "spacing": [{"$id": "default", "verticalSpacing": 3}],
                    "label": [{"$id": "default", "position": "aboveValue", "horizontalAlignment": "left", "textWrap": False, "fontSize": 8.5, "fontFamily": "Segoe UI", "fontColor": _color(MUTED_TEXT)}],
                    "value": [{"$id": "default", "horizontalAlignment": "left", "bold": True, "fontSize": 17, "fontFamily": "Segoe UI Semibold", "fontColor": _color(SLATE_TEXT)}],
                    "referenceLabel": [{"$id": "default", "backgroundShow": False, "paddingIndividual": False, "paddingUniform": 0}],
                    "referenceLabelTitle": [{"$id": "default", "show": False}],
                    "referenceLabelValue": [{"$id": "default", "valueFontFamily": "Segoe UI Semibold", "valueFontSize": 8.5, "valueBold": False, "valueFontColor": _color(TEAL)}],
                    "referenceLabelLayout": [{"$id": "default", "arrangement": "rows", "style": "sentence", "horizontalAlignment": "left", "verticalAlignment": "middle", "labelSpace": 0, "outerPadding": 0}],
                    "accentBar": [{"$id": "default", "show": True, "position": "Left", "width": 4, "color": _color(TEAL)}],
                }
            },
            "tableEx": {
                "*": {
                    "stylePreset": [{"name": "None"}],
                    "grid": [{"gridHorizontal": True, "gridHorizontalColor": _color(GRIDLINE), "gridHorizontalWeight": 1, "rowPadding": 5, "outlineColor": _color(TEAL)}],
                    "columnHeaders": [{"fontColor": _color("#FFFFFF"), "backColor": _color(TEAL), "fontFamily": "Segoe UI Semibold", "fontSize": 8.5}],
                    "values": [{"backColorPrimary": _color(CARD_BG), "backColorSecondary": _color("#F8FAFC"), "fontSize": 8.5}],
                    "total": [{"fontColor": _color(TEAL_DARK), "backColor": _color("#ECFDF5"), "fontSize": 8.5}],
                }
            },
        },
    }


# =============================================================================
# 2. SEMANTIC MODEL (M_v2 over Trino REST API)
# =============================================================================

def _tmdl_type(pbi_type: str) -> tuple[str, str]:
    """Return (tmdl_dataType, M_type)."""
    return {
        "int64": ("int64", "Int64.Type"),
        "double": ("double", "type number"),
        "boolean": ("boolean", "type logical"),
        "string": ("string", "type text"),
        "date": ("dateTime", "type date"),
    }[pbi_type]


def _write_trino_table_tmdl(table_name: str, trino_object: str, cols: list[tuple[str, str]]) -> None:
    sql = f"SELECT {', '.join(c for c, _ in cols)} FROM iceberg.bi_serving.{trino_object}"
    lines = [
        f"table {table_name}",
        f"\tlineageTag: {_tag('tbl/' + table_name)}",
        "",
    ]
    m_types = []
    for col_name, pbi_type in cols:
        dt, mt = _tmdl_type(pbi_type)
        m_types.append(f'{{"{col_name}", {mt}}}')
        lines.append(f"\tcolumn {col_name}")
        lines.append(f"\t\tdataType: {dt}")
        if pbi_type == "date":
            lines.append("\t\tformatString: yyyy-MM-dd")
        lines.append(f"\t\tlineageTag: {_tag(f'col/{table_name}.{col_name}')}")
        lines.append("\t\tsummarizeBy: none")
        lines.append(f"\t\tsourceColumn: {col_name}")
        if pbi_type == "date":
            lines.append("")
            lines.append("\t\tannotation UnderlyingDateTimeDataType = Date")
        lines.append("")

    types_expr = "{" + ", ".join(m_types) + "}"
    lines.extend([
        f"\tpartition {table_name} = m",
        "\t\tmode: import",
        "\t\tsource =",
        "\t\t\t\tlet",
        f'\t\t\t\t    Raw = fnQueryTrino("{sql}"),',
        f'\t\t\t\t    Typed = Table.TransformColumnTypes(Raw, {types_expr}, "en-US")',
        "\t\t\t\tin",
        "\t\t\t\t    Typed",
        "",
        "\tannotation PBI_ResultType = Table",
        "",
    ])
    (M_DEF / "tables" / f"{table_name}.tmdl").write_text("\n".join(lines), encoding="utf-8")


def _write_field_param_tmdl(table_name: str, label_col: str, entries: list[tuple[str, str]]) -> None:
    fields_col = f"{table_name} Fields"
    order_col = f"{table_name} Order"
    tuples = ",\n".join(
        f'\t\t\t\t    ("{label}", NAMEOF(\'KeyMeasures\'[{measure}]), {idx})'
        for idx, (label, measure) in enumerate(entries)
    )
    content = (
        f"table {table_name}\n"
        f"\tlineageTag: {_tag('tbl/' + table_name)}\n\n"
        f"\tcolumn '{label_col}'\n"
        f"\t\tdataType: string\n"
        f"\t\tlineageTag: {_tag(f'col/{table_name}.label')}\n"
        f"\t\tsummarizeBy: none\n"
        f"\t\tsourceColumn: [Value1]\n"
        f"\t\tsortByColumn: '{order_col}'\n\n"
        f"\t\trelatedColumnDetails\n"
        f"\t\t\tgroupByColumn: '{fields_col}'\n\n"
        f"\tcolumn '{fields_col}'\n"
        f"\t\tdataType: string\n"
        f"\t\tisHidden\n"
        f"\t\tlineageTag: {_tag(f'col/{table_name}.fields')}\n"
        f"\t\tsummarizeBy: none\n"
        f"\t\tsourceColumn: [Value2]\n"
        f"\t\tsortByColumn: '{order_col}'\n\n"
        f"\t\textendedProperty ParameterMetadata =\n"
        f"\t\t\t\t{{\n"
        f'\t\t\t\t  "version": 3,\n'
        f'\t\t\t\t  "kind": 2\n'
        f"\t\t\t\t}}\n\n"
        f"\tcolumn '{order_col}'\n"
        f"\t\tdataType: int64\n"
        f"\t\tisHidden\n"
        f"\t\tformatString: 0\n"
        f"\t\tlineageTag: {_tag(f'col/{table_name}.order')}\n"
        f"\t\tsummarizeBy: sum\n"
        f"\t\tsourceColumn: [Value3]\n\n"
        f"\tpartition {table_name} = calculated\n"
        f"\t\tmode: import\n"
        f"\t\tsource =\n"
        f"\t\t\t\t{{\n"
        f"{tuples}\n"
        f"\t\t\t\t}}\n"
    )
    (M_DEF / "tables" / f"{table_name}.tmdl").write_text(content, encoding="utf-8")


TRINO_TABLES: dict[str, tuple[str, list[tuple[str, str]]]] = {
    "NSOAnnual": ("v_nso_national_annual", [
        ("year", "int64"), ("production_t", "double"), ("area_ha", "double"),
        ("publication", "string"), ("geography_scope", "string"),
        ("production_present", "boolean"), ("area_present", "boolean"),
    ]),
    "NSOSeasonal": ("v_nso_national_seasonal", [
        ("year", "int64"), ("season", "string"), ("production_t", "double"),
        ("publication", "string"), ("geography_scope", "string"),
        ("production_present", "boolean"), ("season_label_vi", "string"),
    ]),
    "NSOYield": ("v_nso_reported_yield", [
        ("year", "int64"), ("yield_kg_ha", "double"),
        ("publication", "string"), ("yield_present", "boolean"),
    ]),
    "NSOProvincial": ("v_nso_provincial", [
        ("year", "int64"), ("geography_key", "string"), ("province_name_vi", "string"),
        ("geo_level", "string"), ("geo_level_vi", "string"),
        ("season", "string"), ("season_label_vi", "string"),
        ("area_ha", "double"), ("production_t", "double"), ("yield_kg_ha", "double"),
    ]),
    "FAO": ("v_fao_production", [
        ("year", "int64"), ("geography_key", "string"), ("area_code", "string"),
        ("area_name", "string"), ("area_name_vi", "string"),
        ("is_core_asia_5", "boolean"), ("is_country_scope", "boolean"),
        ("product_key", "string"), ("product_code", "string"),
        ("production_t", "double"), ("area_ha", "double"),
        ("reported_yield_kg_ha", "double"), ("computed_yield_kg_ha", "double"),
        ("production_present", "boolean"), ("area_present", "boolean"), ("yield_present", "boolean"),
        ("paired_valid", "boolean"), ("paired_production_t", "double"), ("paired_area_ha", "double"),
    ]),
    "SUA": ("v_sua_components", [
        ("year", "int64"), ("geography_key", "string"), ("area_code", "string"),
        ("product_key", "string"), ("product_code", "string"),
        ("element_code", "string"), ("metric", "string"), ("metric_vi", "string"),
        ("unit", "string"), ("value_t", "double"),
        ("observation_present", "boolean"), ("aggregation_rule", "string"),
    ]),
    "PSD": ("v_usda_psd", [
        ("market_year", "int64"), ("crop_year", "string"), ("geography_key", "string"),
        ("country", "string"), ("product_key", "string"), ("product", "string"),
        ("attribute", "string"), ("attribute_vi", "string"),
        ("unit", "string"), ("value", "double"),
        ("observation_present", "boolean"), ("aggregation_rule", "string"),
    ]),
    "WB": ("v_wb_benchmark", [
        ("month_date", "date"), ("year", "int64"), ("month_key", "int64"),
        ("series_key", "string"), ("series_code", "string"),
        ("series_name_vi", "string"), ("series_group", "string"),
        ("unit", "string"), ("price_usd_t", "double"),
        ("observation_present", "boolean"), ("numeric_present", "boolean"),
        ("previous_month_numeric", "boolean"),
        ("monthly_change_pct", "double"), ("volatility_12m_pct", "double"),
    ]),
    "USDAPrice": ("v_usda_price_reference", [
        ("reference_year", "int64"), ("reference_period", "string"),
        ("series_key", "string"), ("location", "string"), ("location_vi", "string"),
        ("commodity_class", "string"), ("commodity_class_vi", "string"),
        ("statistic_type", "string"), ("unit", "string"), ("price_usd_t", "double"),
        ("observation_present", "boolean"), ("numeric_present", "boolean"),
    ]),
    "VNQuote": ("v_vn_quote", [
        ("date", "date"), ("year", "int64"), ("series_key", "string"),
        ("market", "string"), ("commodity", "string"), ("price_type", "string"),
        ("unit", "string"), ("currency", "string"), ("information_source", "string"),
        ("price_vnd_kg", "double"), ("observation_present", "boolean"),
        ("numeric_present", "boolean"), ("days_since_previous_quote", "int64"),
        ("series_label", "string"),
    ]),
    "Trade": ("v_trade_vn_bilateral", [
        ("year", "int64"), ("reporter_key", "string"), ("reporter_code", "string"),
        ("partner_key", "string"), ("partner_code", "string"),
        ("partner_name", "string"), ("partner_name_vi", "string"),
        ("product_key", "string"), ("product_code", "string"),
        ("direction", "string"), ("direction_vi", "string"),
        ("is_core_7_partners", "boolean"),
        ("quantity_t", "double"), ("value_usd", "double"), ("unit_value_usd_t", "double"),
        ("quantity_present", "boolean"), ("value_present", "boolean"),
        ("denominator_valid", "boolean"), ("paired_quantity_t", "double"), ("paired_value_usd", "double"),
    ]),
    "ForecastPredictions": ("forecast_predictions_1step", [
        ("month_key", "int64"), ("month_date", "date"),
        ("model_name", "string"), ("model_label_vi", "string"), ("split", "string"),
        ("actual_usd_t", "double"), ("predicted_usd_t", "double"),
        ("error_usd_t", "double"), ("abs_pct_error", "double"),
    ]),
    "ForecastMetrics": ("forecast_metrics_1step", [
        ("model_name", "string"), ("model_label_vi", "string"),
        ("eval_period", "string"), ("eval_period_vi", "string"),
        ("n_months", "int64"), ("mae", "double"), ("rmse", "double"), ("mape", "double"),
    ]),
    "ForecastMultiHorizon": ("forecast_multi_horizon_predictions", [
        ("strategy", "string"), ("strategy_vi", "string"), ("horizon", "int64"),
        ("origin_month_key", "int64"), ("month_key", "int64"), ("month_date", "date"),
        ("model_name", "string"), ("model_label_vi", "string"), ("split", "string"),
        ("actual_usd_t", "double"), ("predicted_usd_t", "double"),
        ("lower_95", "double"), ("upper_95", "double"),
        ("error_usd_t", "double"), ("abs_pct_error", "double"),
    ]),
    "ForecastMultiHorizonMetrics": ("forecast_multi_horizon_metrics", [
        ("strategy", "string"), ("strategy_vi", "string"), ("horizon", "int64"),
        ("model_name", "string"), ("model_label_vi", "string"),
        ("eval_period", "string"), ("eval_period_vi", "string"),
        ("n_months", "int64"), ("mae", "double"), ("rmse", "double"),
        ("mape", "double"), ("smape", "double"), ("mase_vs_naive_h", "double"),
    ]),
    "ForecastFuture2026": ("forecast_future_2026", [
        ("strategy", "string"), ("strategy_vi", "string"), ("horizon", "int64"),
        ("origin_month_key", "int64"), ("month_key", "int64"), ("month_date", "date"),
        ("model_name", "string"), ("model_label_vi", "string"),
        ("predicted_usd_t", "double"), ("lower_95", "double"), ("upper_95", "double"),
        ("pi_method", "string"),
    ]),
    "ForecastDirectVsRecursive": ("forecast_direct_vs_recursive", [
        ("horizon", "int64"), ("model_name", "string"), ("model_label_vi", "string"),
        ("eval_period", "string"), ("eval_period_vi", "string"), ("n_months", "int64"),
        ("direct_mae", "double"), ("recursive_mae", "double"),
        ("delta_mae_rec_minus_dir", "double"), ("pct_diff_mae", "double"),
        ("direct_rmse", "double"), ("recursive_rmse", "double"),
        ("direct_mape", "double"), ("recursive_mape", "double"),
        ("direct_mase", "double"), ("recursive_mase", "double"),
        ("winner", "string"),
    ]),
}


def build_expressions_tmdl() -> None:
    content = '''expression TrinoBaseUrl = "http://127.0.0.1:18080" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]
\tlineageTag: dfccacd8-c940-5109-ba77-84568b2a34fc

\tannotation PBI_ResultType = Text

expression fnQueryTrino =
\t\t(sql as text) as table =>
\t\tlet
\t\t    Base = Text.TrimEnd(TrinoBaseUrl, "/"),
\t\t    InitHeaders = [
\t\t        #"X-Trino-User" = "powerbi",
\t\t        #"X-Trino-Catalog" = "iceberg",
\t\t        #"X-Trino-Schema" = "bi_serving",
\t\t        #"Content-Type" = "text/plain; charset=utf-8"
\t\t    ],
\t\t    PollHeaders = [
\t\t        #"X-Trino-User" = "powerbi"
\t\t    ],
\t\t    FirstResp = Json.Document(
\t\t        Web.Contents(
\t\t            Base,
\t\t            [
\t\t                RelativePath = "v1/statement",
\t\t                Content = Text.ToBinary(sql, TextEncoding.Utf8),
\t\t                Headers = InitHeaders,
\t\t                Timeout = #duration(0, 0, 2, 0),
\t\t                ManualStatusHandling = {400, 500, 503}
\t\t            ]
\t\t        )
\t\t    ),
\t\t    Pages = List.Generate(
\t\t        () => [Resp = FirstResp, Done = false],
\t\t        each not [Done],
\t\t        each
\t\t            if Record.HasFields([Resp], "error") then
\t\t                error ("Trino SQL error: " & Record.FieldOrDefault([Resp][error], "message", "Unknown error"))
\t\t            else if Record.HasFields([Resp], "nextUri") and [Resp][nextUri] <> null then
\t\t                let
\t\t                    parsed = Uri.Parts([Resp][nextUri]),
\t\t                    relPath = Text.TrimStart(parsed[Path], "/"),
\t\t                    qRec = if parsed[Query] = null then [] else parsed[Query],
\t\t                    opts = if Record.FieldCount(qRec) > 0
\t\t                        then [RelativePath = relPath, Query = qRec, Headers = PollHeaders, Timeout = #duration(0, 0, 2, 0), ManualStatusHandling = {400, 500, 503}]
\t\t                        else [RelativePath = relPath, Headers = PollHeaders, Timeout = #duration(0, 0, 2, 0), ManualStatusHandling = {400, 500, 503}],
\t\t                    nextResp = Json.Document(Web.Contents(Base, opts))
\t\t                in
\t\t                    [Resp = nextResp, Done = false]
\t\t            else
\t\t                [Resp = [Resp], Done = true],
\t\t        each [Resp]
\t\t    ),
\t\t    LastPage = List.Last(Pages),
\t\t    CheckedPages = if Record.HasFields(LastPage, "error") then
\t\t        error ("Trino SQL error: " & Record.FieldOrDefault(LastPage[error], "message", "Unknown error"))
\t\t    else
\t\t        Pages,
\t\t    ColLists = List.Select(List.Transform(CheckedPages, each Record.FieldOrDefault(_, "columns", null)), each _ <> null),
\t\t    ColNames = if List.Count(ColLists) > 0 then List.Transform(ColLists{0}, each _[name]) else {},
\t\t    DataChunks = List.Select(List.Transform(CheckedPages, each Record.FieldOrDefault(_, "data", null)), each _ <> null and List.Count(_) > 0),
\t\t    AllRows = List.Combine(DataChunks),
\t\t    ResultTable = if List.Count(ColNames) = 0 then #table({}, {}) else Table.FromRows(AllRows, ColNames)
\t\tin
\t\t    ResultTable
\tlineageTag: dfccacd8-c940-5109-ba77-84568b2a34fd-fn
\tannotation PBI_ResultType = Function
'''
    (M_DEF / "expressions.tmdl").write_text(content, encoding="utf-8")


def build_model_and_relationships() -> None:
    all_tables = [
        "BenchmarkMonth", "CalendarYear", "FAO", "NSOAnnual", "NSOSeasonal", "NSOYield",
        "NSOProvincial", "PSD", "QuoteDate", "SUA", "Trade", "USDAPrice", "VNQuote", "WB",
        "ForecastPredictions", "ForecastMetrics",
        "ForecastMultiHorizon", "ForecastMultiHorizonMetrics",
        "ForecastFuture2026", "ForecastDirectVsRecursive",
        "ParamVNMetric", "ParamFAOMetric", "ParamTradeMetric",
        "KeyMeasures",
    ]
    q_order = json.dumps(all_tables + ["TrinoBaseUrl", "fnQueryTrino"])
    refs = "\n".join(f"ref table {t}" for t in all_tables)
    model_tmdl = (
        "model Model\n"
        "\tculture: vi-VN\n"
        "\tdefaultPowerBIDataSourceVersion: powerBI_V3\n"
        "\tdiscourageImplicitMeasures\n"
        "\tsourceQueryCulture: en-US\n"
        "\tmaxParallelismPerRefresh: 1\n"
        "\tdataAccessOptions\n"
        "\t\tfastCombine\n"
        "\t\tlegacyRedirects\n"
        "\t\treturnErrorValuesAsNull\n\n"
        '\tannotation PBI_ProTooling = ["DevMode","DaxQueryView_Desktop"]\n\n'
        "\tannotation __PBI_TimeIntelligenceEnabled = 0\n\n"
        f"\tannotation PBI_QueryOrder = {q_order}\n\n"
        f"{refs}\n\n"
        "ref cultureInfo vi-VN\n"
    )
    (M_DEF / "model.tmdl").write_text(model_tmdl, encoding="utf-8")

    # CalendarYear combines years from NSOAnnual, NSOProvincial, FAO, SUA, Trade
    cal_tmdl = (
        "table CalendarYear\n"
        "\tlineageTag: 31ddb202-22f0-4382-8d42-8c0890ce106e\n\n"
        "\tcolumn Year\n"
        "\t\tdataType: int64\n"
        "\t\tlineageTag: a3e53243-2bad-4a53-855d-93016c5f1c01\n"
        "\t\tsummarizeBy: none\n"
        "\t\tsourceColumn: Year\n\n"
        "\tpartition CalendarYear = m\n"
        "\t\tmode: import\n"
        "\t\tsource = let ys=List.Combine({NSOAnnual[year],NSOProvincial[year],FAO[year],SUA[year],Trade[year]}), rows=Table.FromList({List.Min(ys)..List.Max(ys)},Splitter.SplitByNothing(),{\"Year\"}), typed=Table.TransformColumnTypes(rows,{{\"Year\",Int64.Type}}) in typed\n"
    )
    (M_DEF / "tables" / "CalendarYear.tmdl").write_text(cal_tmdl, encoding="utf-8")

    rels = (
        "relationship 4090e996-7614-5ee7-a695-e547690b37d5\n\tfromColumn: NSOAnnual.year\n\ttoColumn: CalendarYear.Year\n\n"
        "relationship e622829f-7e44-5ca0-a3f0-196294edbf04\n\tfromColumn: NSOSeasonal.year\n\ttoColumn: CalendarYear.Year\n\n"
        "relationship ab9b30f9-76a8-5a7c-b5ce-e7452d452a02\n\tfromColumn: NSOYield.year\n\ttoColumn: CalendarYear.Year\n\n"
        f"relationship {_tag('rel/NSOProvincial.year')}\n\tfromColumn: NSOProvincial.year\n\ttoColumn: CalendarYear.Year\n\n"
        "relationship b9e51862-9fb6-50cb-bd61-e5587ffd8ad9\n\tfromColumn: FAO.year\n\ttoColumn: CalendarYear.Year\n\n"
        "relationship 36c6c0fc-468e-55a7-a277-1eb87fd9fe73\n\tfromColumn: SUA.year\n\ttoColumn: CalendarYear.Year\n\n"
        "relationship 40e0a428-022e-5920-8e11-f0f2fcab592c\n\tfromColumn: Trade.year\n\ttoColumn: CalendarYear.Year\n\n"
        "relationship 8d4c3337-4454-5043-a2ec-9575be60b359\n\tfromColumn: WB.month_date\n\ttoColumn: BenchmarkMonth.Date\n\n"
        "relationship d8613fec-8397-5470-b421-e597fe0214dc\n\tfromColumn: VNQuote.date\n\ttoColumn: QuoteDate.Date\n"
    )
    (M_DEF / "relationships.tmdl").write_text(rels, encoding="utf-8")


# New/upgraded V2 DAX measures covering 100% of Hải's 19 questions + 63 provinces + multi-horizon 2026
NEW_OR_UPGRADED_MEASURES: list[tuple[str, str, str | None]] = [
    # --- VN National (VN01–VN05) ---
    ("V2 VN Diện tích (ha)", "IF(HASONEVALUE(CalendarYear[Year]), SUM(NSOAnnual[area_ha]), SUM(NSOAnnual[area_ha]))", "#,0"),
    ("V2 VN Năng suất (kg/ha)", "IF(HASONEVALUE(CalendarYear[Year]), MAX(NSOYield[yield_kg_ha]))", "#,0"),
    ("V2 VN Ref Sản lượng", 'VAR y1 = MINX(FILTER(ALLSELECTED(NSOAnnual), NOT ISBLANK(NSOAnnual[production_t])), NSOAnnual[year]) VAR y2 = MAXX(FILTER(ALLSELECTED(NSOAnnual), NOT ISBLANK(NSOAnnual[production_t])), NSOAnnual[year]) VAR v1 = CALCULATE(SUM(NSOAnnual[production_t]), REMOVEFILTERS(CalendarYear), NSOAnnual[year] = y1) VAR v2 = CALCULATE(SUM(NSOAnnual[production_t]), REMOVEFILTERS(CalendarYear), NSOAnnual[year] = y2) VAR pct = IF(y1 < y2 && v1 > 0, DIVIDE(v2 - v1, v1)) RETURN IF(NOT ISBLANK(pct), IF(pct >= 0, "▲ ", "▼ ") & FORMAT(pct, "+0.00%;-0.00%") & " (" & FORMAT(y1, "0") & "–" & FORMAT(y2, "0") & ")", "Năm " & FORMAT(y2, "0") & " · tấn")', "@"),
    ("V2 VN Ref Diện tích", 'VAR y1 = MINX(FILTER(ALLSELECTED(NSOAnnual), NOT ISBLANK(NSOAnnual[area_ha])), NSOAnnual[year]) VAR y2 = MAXX(FILTER(ALLSELECTED(NSOAnnual), NOT ISBLANK(NSOAnnual[area_ha])), NSOAnnual[year]) VAR v1 = CALCULATE(SUM(NSOAnnual[area_ha]), REMOVEFILTERS(CalendarYear), NSOAnnual[year] = y1) VAR v2 = CALCULATE(SUM(NSOAnnual[area_ha]), REMOVEFILTERS(CalendarYear), NSOAnnual[year] = y2) VAR pct = IF(y1 < y2 && v1 > 0, DIVIDE(v2 - v1, v1)) RETURN IF(NOT ISBLANK(pct), IF(pct >= 0, "▲ ", "▼ ") & FORMAT(pct, "+0.00%;-0.00%") & " (" & FORMAT(y1, "0") & "–" & FORMAT(y2, "0") & ")", "Năm " & FORMAT(y2, "0") & " · ha")', "@"),
    ("V2 VN Ref Năng suất", 'VAR y1 = MINX(FILTER(ALLSELECTED(NSOYield), NOT ISBLANK(NSOYield[yield_kg_ha])), NSOYield[year]) VAR y2 = MAXX(FILTER(ALLSELECTED(NSOYield), NOT ISBLANK(NSOYield[yield_kg_ha])), NSOYield[year]) VAR v1 = CALCULATE(MAX(NSOYield[yield_kg_ha]), REMOVEFILTERS(CalendarYear), NSOYield[year] = y1) VAR v2 = CALCULATE(MAX(NSOYield[yield_kg_ha]), REMOVEFILTERS(CalendarYear), NSOYield[year] = y2) VAR pct = IF(y1 < y2 && v1 > 0, DIVIDE(v2 - v1, v1)) RETURN IF(NOT ISBLANK(pct), IF(pct >= 0, "▲ ", "▼ ") & FORMAT(pct, "+0.00%;-0.00%") & " (" & FORMAT(y1, "0") & "–" & FORMAT(y2, "0") & ")", "Năm " & FORMAT(y2, "0") & " · kg/ha")', "@"),
    # --- NSO 63 Provinces & 6 Regions ---
    ("V2 Tỉnh Năm mới nhất", "MAX(NSOProvincial[year])", "0"),
    ("V2 Tỉnh Sản lượng (tấn)", "SUM(NSOProvincial[production_t])", "#,0"),
    ("V2 Tỉnh Diện tích (ha)", "SUM(NSOProvincial[area_ha])", "#,0"),
    ("V2 Tỉnh Năng suất (kg/ha)", "IF(HASONEVALUE(NSOProvincial[province_name_vi]) && HASONEVALUE(CalendarYear[Year]), MAX(NSOProvincial[yield_kg_ha]), DIVIDE(1000 * SUM(NSOProvincial[production_t]), SUM(NSOProvincial[area_ha])))", "#,0"),
    ("V2 Tỉnh Sản lượng năm mới nhất", 'VAR y = MAX(NSOProvincial[year]) RETURN CALCULATE(SUM(NSOProvincial[production_t]), REMOVEFILTERS(CalendarYear), NSOProvincial[year] = y, NSOProvincial[geo_level] = "province")', "#,0"),
    ("V2 Tỉnh Diện tích năm mới nhất", 'VAR y = MAX(NSOProvincial[year]) RETURN CALCULATE(SUM(NSOProvincial[area_ha]), REMOVEFILTERS(CalendarYear), NSOProvincial[year] = y, NSOProvincial[geo_level] = "province")', "#,0"),
    ("V2 Tỉnh Năng suất năm mới nhất", 'VAR y = MAX(NSOProvincial[year]) RETURN CALCULATE(IF(HASONEVALUE(NSOProvincial[province_name_vi]), MAX(NSOProvincial[yield_kg_ha]), DIVIDE(1000 * SUM(NSOProvincial[production_t]), SUM(NSOProvincial[area_ha]))), REMOVEFILTERS(CalendarYear), NSOProvincial[year] = y, NSOProvincial[geo_level] = "province")', "#,0"),
    ("V2 Vùng Sản lượng năm mới nhất", 'VAR y = MAX(NSOProvincial[year]) RETURN CALCULATE(SUM(NSOProvincial[production_t]), REMOVEFILTERS(CalendarYear), NSOProvincial[year] = y, NSOProvincial[geo_level] = "region")', "#,0"),
    ("V2 Tỉnh Tỷ trọng SL (%)", 'VAR cur = [V2 Tỉnh Sản lượng năm mới nhất] VAR tot = CALCULATE([V2 Tỉnh Sản lượng năm mới nhất], ALLSELECTED(NSOProvincial[province_name_vi])) RETURN DIVIDE(cur, tot)', "0.00%"),
    ("V2 Tỉnh Dẫn đầu SL", 'VAR y = MAX(NSOProvincial[year]) VAR tbl = CALCULATETABLE(SUMMARIZE(NSOProvincial, NSOProvincial[province_name_vi], "val", SUM(NSOProvincial[production_t])), REMOVEFILTERS(CalendarYear), NSOProvincial[year] = y, NSOProvincial[geo_level] = "province") VAR top1 = TOPN(1, tbl, [val], DESC) RETURN MAXX(top1, NSOProvincial[province_name_vi])', "@"),
    ("V2 Tỉnh Ref Dẫn đầu SL", 'VAR y = MAX(NSOProvincial[year]) VAR tbl = CALCULATETABLE(SUMMARIZE(NSOProvincial, NSOProvincial[province_name_vi], "val", SUM(NSOProvincial[production_t])), REMOVEFILTERS(CalendarYear), NSOProvincial[year] = y, NSOProvincial[geo_level] = "province") VAR v = MAXX(tbl, [val]) RETURN "Năm " & FORMAT(y, "0") & " · " & FORMAT(DIVIDE(v, 1000000), "#,0.00") & " tr tấn"', "@"),
    ("V2 Tỉnh Dẫn đầu NS", 'VAR y = MAX(NSOProvincial[year]) VAR tbl = CALCULATETABLE(SUMMARIZE(NSOProvincial, NSOProvincial[province_name_vi], "val", MAX(NSOProvincial[yield_kg_ha])), REMOVEFILTERS(CalendarYear), NSOProvincial[year] = y, NSOProvincial[geo_level] = "province") VAR top1 = TOPN(1, tbl, [val], DESC) RETURN MAXX(top1, NSOProvincial[province_name_vi])', "@"),
    ("V2 Tỉnh Ref Dẫn đầu NS", 'VAR y = MAX(NSOProvincial[year]) VAR tbl = CALCULATETABLE(SUMMARIZE(NSOProvincial, NSOProvincial[province_name_vi], "val", MAX(NSOProvincial[yield_kg_ha])), REMOVEFILTERS(CalendarYear), NSOProvincial[year] = y, NSOProvincial[geo_level] = "province") VAR v = MAXX(tbl, [val]) RETURN FORMAT(v, "#,0") & " kg/ha"', "@"),
    ("V2 Tỉnh Số lượng", 'VAR y = MAX(NSOProvincial[year]) RETURN CALCULATE(DISTINCTCOUNT(NSOProvincial[province_name_vi]), REMOVEFILTERS(CalendarYear), NSOProvincial[year] = y, NSOProvincial[geo_level] = "province")', "#,0"),
    ("V2 Tỉnh Ref Năm", '"Năm " & FORMAT(MAX(NSOProvincial[year]), "0") & " · " & FORMAT([V2 Tỉnh Số lượng], "#,0") & " tỉnh/TP"', "@"),
    # --- FAO Global (FAO01–FAO03) ---
    ("V2 FAO Tổng diện tích (ha)", "SUM(FAO[area_ha])", "#,0"),
    ("V2 FAO Tăng trưởng diện tích (%)", "VAR y1 = MIN(FAO[year]) VAR y2 = MAX(FAO[year]) VAR v1 = CALCULATE(SUM(FAO[area_ha]), REMOVEFILTERS(CalendarYear), FAO[year] = y1) VAR v2 = CALCULATE(SUM(FAO[area_ha]), REMOVEFILTERS(CalendarYear), FAO[year] = y2) RETURN IF(y1 < y2 && v1 > 0, DIVIDE(v2 - v1, v1))", "+0.00%;-0.00%;0.00%"),
    ("V2 FAO Tăng trưởng năng suất (%)", "VAR y1 = MIN(FAO[year]) VAR y2 = MAX(FAO[year]) VAR v1 = CALCULATE(DIVIDE(1000 * SUM(FAO[paired_production_t]), SUM(FAO[paired_area_ha])), REMOVEFILTERS(CalendarYear), FAO[year] = y1) VAR v2 = CALCULATE(DIVIDE(1000 * SUM(FAO[paired_production_t]), SUM(FAO[paired_area_ha])), REMOVEFILTERS(CalendarYear), FAO[year] = y2) RETURN IF(y1 < y2 && v1 > 0, DIVIDE(v2 - v1, v1))", "+0.00%;-0.00%;0.00%"),
    ("V2 FAO Ref Sản lượng", 'VAR pct = [V2 FAO Tăng trưởng sản lượng (%)] VAR y1 = MIN(FAO[year]) VAR y2 = MAX(FAO[year]) RETURN IF(NOT ISBLANK(pct), IF(pct >= 0, "▲ ", "▼ ") & FORMAT(pct, "+0.00%;-0.00%") & " (" & FORMAT(y1, "0") & "–" & FORMAT(y2, "0") & ")", "Năm " & FORMAT(y2, "0") & " · CPC 0113")', "@"),
    ("V2 FAO Ref Diện tích", 'VAR pct = [V2 FAO Tăng trưởng diện tích (%)] VAR y1 = MIN(FAO[year]) VAR y2 = MAX(FAO[year]) RETURN IF(NOT ISBLANK(pct), IF(pct >= 0, "▲ ", "▼ ") & FORMAT(pct, "+0.00%;-0.00%") & " (" & FORMAT(y1, "0") & "–" & FORMAT(y2, "0") & ")", "Năm " & FORMAT(y2, "0") & " · ha")', "@"),
    ("V2 FAO Ref Năng suất", 'VAR pct = [V2 FAO Tăng trưởng năng suất (%)] VAR y1 = MIN(FAO[year]) VAR y2 = MAX(FAO[year]) RETURN IF(NOT ISBLANK(pct), IF(pct >= 0, "▲ ", "▼ ") & FORMAT(pct, "+0.00%;-0.00%") & " (" & FORMAT(y1, "0") & "–" & FORMAT(y2, "0") & ")", "Năm " & FORMAT(y2, "0") & " · kg/ha")', "@"),
    # --- SUA & PSD (SUA01–02, PSD01–02) ---
    ("V2 SUA Tiêu dùng theo năm", 'CALCULATE(SUM(SUA[value_t]), SUA[metric] = "food_supply_quantity_t")', "#,0"),
    ("V2 SUA Tồn kho đầu kỳ theo năm", 'CALCULATE(SUM(SUA[value_t]), SUA[metric] = "opening_stocks_t")', "#,0"),
    ("V2 SUA Ref Tiêu dùng", 'VAR y1 = MIN(SUA[year]) VAR y2 = MAX(SUA[year]) VAR v1 = CALCULATE(SUM(SUA[value_t]), REMOVEFILTERS(SUA[year]), SUA[year] = y1, SUA[metric] = "food_supply_quantity_t") VAR v2 = CALCULATE(SUM(SUA[value_t]), REMOVEFILTERS(SUA[year]), SUA[year] = y2, SUA[metric] = "food_supply_quantity_t") VAR pct = IF(y1 < y2 && v1 > 0, DIVIDE(v2 - v1, v1)) RETURN IF(NOT ISBLANK(pct), IF(pct >= 0, "▲ ", "▼ ") & FORMAT(pct, "+0.00%;-0.00%") & " (" & FORMAT(y1, "0") & "–" & FORMAT(y2, "0") & ")", "FAOSTAT SUA · " & FORMAT(y2, "0"))', "@"),
    ("V2 SUA Ref Tồn kho", 'VAR y1 = MIN(SUA[year]) VAR y2 = MAX(SUA[year]) VAR v1 = CALCULATE(SUM(SUA[value_t]), REMOVEFILTERS(SUA[year]), SUA[year] = y1, SUA[metric] = "opening_stocks_t") VAR v2 = CALCULATE(SUM(SUA[value_t]), REMOVEFILTERS(SUA[year]), SUA[year] = y2, SUA[metric] = "opening_stocks_t") VAR pct = IF(y1 < y2 && v1 > 0, DIVIDE(v2 - v1, v1)) RETURN IF(NOT ISBLANK(pct), IF(pct >= 0, "▲ ", "▼ ") & FORMAT(pct, "+0.00%;-0.00%") & " (" & FORMAT(y1, "0") & "–" & FORMAT(y2, "0") & ")", "FAOSTAT SUA · " & FORMAT(y2, "0"))', "@"),
    ("V2 PSD Sản lượng năm mới nhất", 'VAR my = MAX(PSD[market_year]) RETURN CALCULATE(SUM(PSD[value]), REMOVEFILTERS(PSD[market_year]), PSD[market_year] = my, PSD[attribute] = "Production")', "#,0"),
    ("V2 PSD Ref Tồn kho", 'VAR y1 = MAX(2010, MIN(PSD[market_year])) VAR y2 = MAX(PSD[market_year]) VAR v1 = CALCULATE(SUM(PSD[value]), REMOVEFILTERS(PSD[market_year]), PSD[market_year] = y1, PSD[attribute] = "Ending Stocks") VAR v2 = CALCULATE(SUM(PSD[value]), REMOVEFILTERS(PSD[market_year]), PSD[market_year] = y2, PSD[attribute] = "Ending Stocks") VAR pct = IF(y1 < y2 && v1 > 0, DIVIDE(v2 - v1, v1)) RETURN IF(NOT ISBLANK(pct), IF(pct >= 0, "▲ ", "▼ ") & FORMAT(pct, "+0.00%;-0.00%") & " (MY " & FORMAT(y1, "0") & "–" & FORMAT(y2, "0") & ")", "MY " & FORMAT(y2, "0"))', "@"),
    ("V2 PSD Ref Sản lượng", 'VAR y1 = MAX(2010, MIN(PSD[market_year])) VAR y2 = MAX(PSD[market_year]) VAR v1 = CALCULATE(SUM(PSD[value]), REMOVEFILTERS(PSD[market_year]), PSD[market_year] = y1, PSD[attribute] = "Production") VAR v2 = CALCULATE(SUM(PSD[value]), REMOVEFILTERS(PSD[market_year]), PSD[market_year] = y2, PSD[attribute] = "Production") VAR pct = IF(y1 < y2 && v1 > 0, DIVIDE(v2 - v1, v1)) RETURN IF(NOT ISBLANK(pct), IF(pct >= 0, "▲ ", "▼ ") & FORMAT(pct, "+0.00%;-0.00%") & " (MY " & FORMAT(y1, "0") & "–" & FORMAT(y2, "0") & ")", "MY " & FORMAT(y2, "0"))', "@"),
    ("V2 PSD Sản lượng theo năm", 'CALCULATE(SUM(PSD[value]), PSD[attribute] = "Production")', "#,0"),
    ("V2 PSD Tiêu dùng theo năm", 'CALCULATE(SUM(PSD[value]), PSD[attribute] = "Domestic Consumption")', "#,0"),
    ("V2 PSD Tồn kho theo năm", 'CALCULATE(SUM(PSD[value]), PSD[attribute] = "Ending Stocks")', "#,0"),
    # --- Prices (PR01–PR03) ---
    ("V2 VN Giá tối thiểu (VND/kg)", "MIN(VNQuote[price_vnd_kg])", "#,0"),
    ("V2 VN Số ngày báo giá", "DISTINCTCOUNT(VNQuote[date])", "#,0"),
    ("V2 VN Biên độ giá (VND/kg)", 'IF(COUNTROWS(VNQuote) > 0, FORMAT(MIN(VNQuote[price_vnd_kg]), "#,0") & "–" & FORMAT(MAX(VNQuote[price_vnd_kg]), "#,0"), "Không có")', "@"),
    ("V2 VN Ref Biên độ", 'FORMAT(DISTINCTCOUNT(VNQuote[date]), "#,0") & " ngày · VND/kg"', "@"),
    ("V2 VN Giá ngày (VND/kg)", "AVERAGE(VNQuote[price_vnd_kg])", "#,0"),
    ("V2 WB Ref Volatility", 'VAR mv = MAX(WB[volatility_12m_pct]) VAR dt = MAXX(FILTER(WB, WB[volatility_12m_pct] = mv), WB[month_date]) RETURN IF(NOT ISBLANK(dt), "Đỉnh " & FORMAT(dt, "MM/yyyy") & " · rủi ro 12T", "Biến động trượt 12T")', "@"),
    # --- Trade (TR01–TR04) ---
    ("V2 TM Tỷ trọng kim ngạch (%)", "DIVIDE(SUM(Trade[value_usd]), CALCULATE(SUM(Trade[value_usd]), ALLSELECTED(Trade[partner_name_vi])))", "0.0%"),
    ("V2 TM Tăng trưởng khối lượng (%)", "VAR y1 = MINX(ALLSELECTED(CalendarYear[Year]), CalendarYear[Year]) VAR y2 = MAXX(ALLSELECTED(CalendarYear[Year]), CalendarYear[Year]) VAR v1 = CALCULATE(SUM(Trade[quantity_t]), REMOVEFILTERS(CalendarYear), CalendarYear[Year] = y1) VAR v2 = CALCULATE(SUM(Trade[quantity_t]), REMOVEFILTERS(CalendarYear), CalendarYear[Year] = y2) RETURN IF(y1 < y2 && v1 > 0, DIVIDE(v2 - v1, v1))", "+0.00%;-0.00%;0.00%"),
    ("V2 TM Tăng trưởng đơn giá (%)", "VAR y1 = MINX(ALLSELECTED(CalendarYear[Year]), CalendarYear[Year]) VAR y2 = MAXX(ALLSELECTED(CalendarYear[Year]), CalendarYear[Year]) VAR u1 = CALCULATE(DIVIDE(SUM(Trade[paired_value_usd]), SUM(Trade[paired_quantity_t])), REMOVEFILTERS(CalendarYear), CalendarYear[Year] = y1) VAR u2 = CALCULATE(DIVIDE(SUM(Trade[paired_value_usd]), SUM(Trade[paired_quantity_t])), REMOVEFILTERS(CalendarYear), CalendarYear[Year] = y2) RETURN IF(y1 < y2 && u1 > 0, DIVIDE(u2 - u1, u1))", "+0.00%;-0.00%;0.00%"),
    # --- Forecasting Multi-Horizon & 01–06/2026 ---
    ("V2 DB MH MAPE (%)", "AVERAGE(ForecastMultiHorizonMetrics[mape])", '0.00"%"'),
    ("V2 DB MH MAE (USD/t)", "AVERAGE(ForecastMultiHorizonMetrics[mae])", "#,0.00"),
    ("V2 DB MH RMSE (USD/t)", "AVERAGE(ForecastMultiHorizonMetrics[rmse])", "#,0.00"),
    ("V2 DB MH MASE", "AVERAGE(ForecastMultiHorizonMetrics[mase_vs_naive_h])", "0.000"),
    ("V2 DB 2026 Dự báo (USD/t)", "AVERAGE(ForecastFuture2026[predicted_usd_t])", "$#,0.00"),
    ("V2 DB 2026 Cận dưới 95%", "AVERAGE(ForecastFuture2026[lower_95])", "$#,0.00"),
    ("V2 DB 2026 Cận trên 95%", "AVERAGE(ForecastFuture2026[upper_95])", "$#,0.00"),
    ("V2 DB 2026 Giá TB 6T", 'CALCULATE(AVERAGE(ForecastFuture2026[predicted_usd_t]), ForecastFuture2026[model_name] = "sarimax_exog", ForecastFuture2026[strategy] = "direct")', "$#,0.00"),
    ("V2 DB 2026 Ref Khoảng 95%", 'VAR lo = CALCULATE(MIN(ForecastFuture2026[lower_95]), ForecastFuture2026[model_name] = "sarimax_exog", ForecastFuture2026[strategy] = "direct") VAR hi = CALCULATE(MAX(ForecastFuture2026[upper_95]), ForecastFuture2026[model_name] = "sarimax_exog", ForecastFuture2026[strategy] = "direct") RETURN "95% CI: " & FORMAT(lo, "$#,0") & "–" & FORMAT(hi, "$#,0")', "@"),
    ("V2 DB MH MAPE h=3", 'CALCULATE(AVERAGE(ForecastMultiHorizonMetrics[mape]), ForecastMultiHorizonMetrics[horizon] = 3, ForecastMultiHorizonMetrics[model_name] = "sarimax_exog", ForecastMultiHorizonMetrics[strategy] = "direct", ForecastMultiHorizonMetrics[eval_period] = "2023-2025")', '0.00"%"'),
    ("V2 DB MH MAPE h=6", 'CALCULATE(AVERAGE(ForecastMultiHorizonMetrics[mape]), ForecastMultiHorizonMetrics[horizon] = 6, ForecastMultiHorizonMetrics[model_name] = "sarimax_exog", ForecastMultiHorizonMetrics[strategy] = "direct", ForecastMultiHorizonMetrics[eval_period] = "2023-2025")', '0.00"%"'),
    ("V2 DB MH Ref h=6", '"h=6: " & FORMAT([V2 DB MH MAPE h=6], "0.00") & "% · SARIMAX"', "@"),
    ("V2 DB Direct Win Rate", 'VAR d = CALCULATE(COUNTROWS(ForecastDirectVsRecursive), ForecastDirectVsRecursive[winner] = "direct") VAR tot = CALCULATE(COUNTROWS(ForecastDirectVsRecursive), ForecastDirectVsRecursive[winner] IN {"direct","recursive"}) RETURN IF(tot > 0, FORMAT(d, "0") & "/" & FORMAT(tot, "0") & " kèo", "—")', "@"),
    ("V2 DB Direct Win Ref", 'VAR r = CALCULATE(COUNTROWS(ForecastDirectVsRecursive), ForecastDirectVsRecursive[winner] = "recursive") RETURN "Direct thắng · Recursive: " & FORMAT(r, "0")', "@"),
    ("V2 DB DVR Direct MAE", "AVERAGE(ForecastDirectVsRecursive[direct_mae])", "#,0.00"),
    ("V2 DB DVR Recursive MAE", "AVERAGE(ForecastDirectVsRecursive[recursive_mae])", "#,0.00"),
    ("V2 DB MH MAPE SARIMAX", 'CALCULATE(AVERAGE(ForecastMultiHorizonMetrics[mape]), ForecastMultiHorizonMetrics[model_name] = "sarimax_exog")', '0.00"%"'),
    ("V2 DB MH MAPE XGB Đối thủ", 'CALCULATE(AVERAGE(ForecastMultiHorizonMetrics[mape]), ForecastMultiHorizonMetrics[model_name] = "xgb_competitor")', '0.00"%"'),
    ("V2 DB MH MAPE Naive", 'CALCULATE(AVERAGE(ForecastMultiHorizonMetrics[mape]), ForecastMultiHorizonMetrics[model_name] = "naive")', '0.00"%"'),
    ("V2 DB MH MAPE SARIMA", 'CALCULATE(AVERAGE(ForecastMultiHorizonMetrics[mape]), ForecastMultiHorizonMetrics[model_name] = "sarima")', '0.00"%"'),
    ("V2 DB MH MAPE XGB Cơ bản", 'CALCULATE(AVERAGE(ForecastMultiHorizonMetrics[mape]), ForecastMultiHorizonMetrics[model_name] = "xgb_base")', '0.00"%"'),
]


def upgrade_key_measures() -> None:
    km_path = M_DEF / "tables" / "KeyMeasures.tmdl"
    text = km_path.read_text(encoding="utf-8")

    # Remove existing blocks for any measure we're replacing cleanly
    replace_names = {name for name, _, _ in NEW_OR_UPGRADED_MEASURES}
    out_lines: list[str] = []
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        m = re.match(r"^\tmeasure '([^']+)'\s*=", line)
        if m and m.group(1) in replace_names:
            i += 1
            while i < len(lines) and (lines[i].startswith("\t\t") or lines[i].strip() == ""):
                i += 1
            continue
        out_lines.append(line)
        i += 1

    # Splice new measures right before `column _placeholder`
    insert_idx = next(
        (idx for idx, ln in enumerate(out_lines) if ln.strip() == "column _placeholder"),
        len(out_lines),
    )
    new_block: list[str] = []
    for name, expr, fmt in NEW_OR_UPGRADED_MEASURES:
        new_block.append(f"\tmeasure '{name}' = {expr}")
        if fmt:
            new_block.append(f"\t\tformatString: {fmt}")
        new_block.append(f"\t\tlineageTag: {_tag('meas/' + name)}")
        new_block.append("")

    final_lines = out_lines[:insert_idx] + new_block + out_lines[insert_idx:]
    km_path.write_text("\n".join(final_lines) + "\n", encoding="utf-8")


# =============================================================================
# 3. PBIR VISUAL HELPERS (Strict Pixel Grid, Zero Overlap, Clean Hierarchy)
# =============================================================================

def _card_chrome(border_color: str = BORDER, shadow: bool = True, radius: int = 8) -> dict:
    return {
        "background": [{"properties": {"show": _lit("true"), "color": _color(CARD_BG), "transparency": _lit("0D")}}],
        "border": [{"properties": {"show": _lit("true"), "color": _color(border_color), "radius": _lit(f"{radius}D"), "width": _lit("1D")}}],
        "dropShadow": [{"properties": {
            "show": _lit("true" if shadow else "false"),
            "color": _color(SLATE_TEXT), "preset": _lit("'Custom'"),
            "angle": _lit("90D"), "shadowDistance": _lit("1D"), "shadowBlur": _lit("6D"),
            "shadowSpread": _lit("0D"), "transparency": _lit("96D"),
        }}],
    }


def _title_subtitle(title: str, subtitle: str = "") -> dict:
    out = {
        "title": [{"properties": {
            "show": _lit("true"), "text": _lit(f"'{title}'"),
            "fontSize": _lit("10D"), "fontColor": _color(SLATE_TEXT),
            "fontFamily": _lit("'Segoe UI Semibold'"),
        }}],
        "subTitle": [{"properties": {
            "show": _lit("true" if subtitle else "false"),
            "text": _lit(f"'{subtitle}'"),
            "fontSize": _lit("7.5D"), "fontColor": _color(MUTED_TEXT),
            "fontFamily": _lit("'Segoe UI'"),
        }}],
    }
    return out


def _pos(x: int, y: int, w: int, h: int, z: int, tab: int) -> dict:
    return {"x": x, "y": y, "z": z, "width": w, "height": h, "tabOrder": tab}


def _make_rect(name: str, x: int, y: int, w: int, h: int, fill_hex: str, z: int = 0) -> dict:
    return {
        "$schema": SCHEMA_VISUAL,
        "name": name,
        "position": _pos(x, y, w, h, z, z),
        "visual": {
            "visualType": "shape",
            "objects": {
                "shape": [{"properties": {"tileShape": _lit("'rectangle'")}}],
                "fill": [{"properties": {"show": _lit("true"), "fillColor": _color(fill_hex), "transparency": _lit("0D")}, "selector": {"id": "default"}}],
                "outline": [{"properties": {"show": _lit("false")}, "selector": {"id": "default"}}],
            },
            "visualContainerObjects": {
                "background": [{"properties": {"show": _lit("false")}}],
                "border": [{"properties": {"show": _lit("false")}}],
                "dropShadow": [{"properties": {"show": _lit("false")}}],
                "visualHeader": [{"properties": {"show": _lit("false")}}],
                "title": [{"properties": {"show": _lit("false")}}],
            },
        },
    }


def _make_textbox(name: str, x: int, y: int, w: int, h: int, paras: list[list[tuple[str, str, str, bool]]], z: int = 1, hidden: bool = False) -> dict:
    """paras = list of paragraphs, each a list of (text, fontSize, hexColor, bold)."""
    pbir_paras = [
        {"textRuns": [
            {"value": txt, "textStyle": {"fontFamily": "Segoe UI Semibold" if bold else "Segoe UI", "fontWeight": "bold" if bold else "normal", "fontSize": fsize, "color": col}}
            for txt, fsize, col, bold in runs
        ]}
        for runs in paras
    ]
    v = {
        "$schema": SCHEMA_VISUAL,
        "name": name,
        "position": _pos(x, y, w, h, z, z),
        "visual": {
            "visualType": "textbox",
            "objects": {"general": [{"properties": {"paragraphs": pbir_paras}}]},
            "visualContainerObjects": {
                "background": [{"properties": {"show": _lit("false")}}],
                "border": [{"properties": {"show": _lit("false")}}],
                "dropShadow": [{"properties": {"show": _lit("false")}}],
                "visualHeader": [{"properties": {"show": _lit("false")}}],
                "title": [{"properties": {"show": _lit("false")}}],
                "padding": [{"properties": {"top": _lit("0D"), "bottom": _lit("0D"), "left": _lit("0D"), "right": _lit("0D")}}],
            },
        },
    }
    if hidden:
        v["isHidden"] = True
    return v


def _make_sidebar(page_title: str, page_subtitle: str) -> list[dict]:
    """Fixed dark emerald sidebar (168×720) + clean top header title."""
    brand = _make_textbox(
        "sb_brand", 14, 16, 140, 56,
        [
            [("TLCN LAKEHOUSE", "7.5pt", GOLD_LIGHT, True)],
            [("Lúa Gạo VN", "13pt", "#FFFFFF", True)],
            [("Trino · Iceberg", "7.5pt", MINT_TEXT, False)],
        ],
        z=2,
    )
    nav = {
        "$schema": SCHEMA_VISUAL,
        "name": "sb_nav",
        "position": _pos(10, 86, 148, 300, 3, 3),
        "visual": {
            "visualType": "pageNavigator",
            "objects": {
                "pages": [{"properties": {"showHiddenPages": _lit("false"), "showTooltipPages": _lit("false")}}],
                "layout": [{"properties": {"orientation": _lit("0D"), "cellPadding": _lit("6D")}}],
                "shape": [{"properties": {"tileShape": _lit("'rectangle'"), "roundEdge": _lit("6D")}, "selector": {"id": "default"}}],
                "fill": [
                    {"properties": {"show": _lit("true")}},
                    {"properties": {"fillColor": _color(SIDEBAR_BG), "transparency": _lit("100D")}, "selector": {"id": "default"}},
                    {"properties": {"fillColor": _color(SIDEBAR_HOVER), "transparency": _lit("0D")}, "selector": {"id": "hover"}},
                    {"properties": {"fillColor": _color(TEAL), "transparency": _lit("0D")}, "selector": {"id": "selected"}},
                ],
                "outline": [
                    {"properties": {"show": _lit("false")}, "selector": {"id": "default"}},
                    {"properties": {"show": _lit("true"), "lineColor": _color(GOLD_LIGHT), "weight": _lit("1D")}, "selector": {"id": "selected"}},
                ],
                "text": [
                    {"properties": {"fontColor": _color("#D1FAE5"), "fontSize": _lit("9D"), "horizontalAlignment": _lit("'left'")}, "selector": {"id": "default"}},
                    {"properties": {"fontColor": _color("#FFFFFF"), "fontSize": _lit("9D"), "horizontalAlignment": _lit("'left'")}, "selector": {"id": "selected"}},
                ],
            },
            "visualContainerObjects": {
                "background": [{"properties": {"show": _lit("false")}}],
                "border": [{"properties": {"show": _lit("false")}}],
                "dropShadow": [{"properties": {"show": _lit("false")}}],
                "visualHeader": [{"properties": {"show": _lit("false")}}],
                "title": [{"properties": {"show": _lit("false")}}],
            },
        },
    }
    footer = _make_textbox(
        "sb_status", 14, 640, 140, 62,
        [
            [("● Trino 448 Live", "7.5pt", "#34D399", True)],
            [("iceberg.bi_serving", "7pt", MINT_TEXT, False)],
            [("19/19 câu hỏi Hải", "7pt", "#D1FAE5", False)],
        ],
        z=2,
    )
    header = _make_textbox(
        "pg_header", CX, HDR_Y, 476, HDR_H,
        [
            [(page_title, "14pt", SLATE_TEXT, True)],
            [(page_subtitle, "8pt", MUTED_TEXT, False)],
        ],
        z=4,
    )
    return [_make_rect("sb_bg", 0, 0, SB_W, 720, SIDEBAR_BG, z=0), brand, nav, footer, header]


def _make_slicer(
    name: str, x: int, y: int, w: int, h: int, entity: str, prop: str, label: str,
    mode: str = "Dropdown", z: int = 5, hidden: bool = False, single_select: bool = False,
) -> dict:
    v = {
        "$schema": SCHEMA_VISUAL,
        "name": name,
        "position": _pos(x, y, w, h, z, z),
        "visual": {
            "visualType": "slicer",
            "query": {"queryState": {"Values": {"projections": [{
                "field": _col_field(entity, prop),
                "queryRef": f"{entity}.{prop}",
                "active": True,
                "displayName": label,
            }]}}},
            "objects": {
                "data": [{"properties": {"mode": _lit(f"'{mode}'")}}],
                "selection": [{"properties": {
                    "singleSelect": _lit("true" if single_select else "false"),
                    "selectAllCheckboxEnabled": _lit("false" if mode == "Basic" else "true"),
                }}],
                "header": [{"properties": {"show": _lit("false")}}],
                "general": [{"properties": {"orientation": _lit("1D")}}] if mode == "Basic" else [{"properties": {}}],
            },
            "visualContainerObjects": {
                **_card_chrome(shadow=False, radius=8),
                "visualHeader": [{"properties": {"show": _lit("false")}}],
                "title": [{"properties": {
                    "show": _lit("false" if mode == "Basic" else "true"),
                    "text": _lit(f"'{label}'"),
                    "fontSize": _lit("7.5D"),
                    "fontColor": _color(MUTED_TEXT),
                }}],
                "padding": [{"properties": {
                    "top": _lit("2D"), "bottom": _lit("2D"),
                    "left": _lit("6D"), "right": _lit("6D"),
                }}],
            },
            "drillFilterOtherVisuals": True,
        },
    }
    if hidden:
        v["isHidden"] = True
    return v


def _make_kpi(
    name: str, x: int, y: int, w: int, h: int, label: str, measure: str,
    ref_measure: str | None = None, accent_hex: str = TEAL, z: int = 10, hidden: bool = False,
    font_size: str = "16D",
) -> dict:
    objs: dict = {
        "layout": [{"properties": {
            "calloutSize": _lit("72D"), "alignment": _lit("'middle'"), "cellPadding": _lit("0D"),
            "backgroundShow": _lit("false"), "paddingIndividual": _lit("false"), "paddingUniform": _lit("0D"),
        }}],
        "fillCustom": [{"properties": {"show": _lit("false")}, "selector": {"id": "default"}}],
        "outline": [{"properties": {"show": _lit("false")}, "selector": {"id": "default"}}],
        "shadowCustom": [{"properties": {"show": _lit("false")}, "selector": {"id": "default"}}],
        "divider": [{"properties": {"show": _lit("false")}, "selector": {"id": "default"}}],
        "accentBar": [{"properties": {"show": _lit("true"), "position": _lit("'Left'"), "width": _lit("4D"), "color": _color(accent_hex)}, "selector": {"id": "default"}}],
        "spacing": [{"properties": {"verticalSpacing": _lit("3D")}, "selector": {"id": "default"}}],
        "value": [{"properties": {
            "fontSize": _lit(font_size), "labelDisplayUnits": _lit("1D"),
            "horizontalAlignment": _lit("'left'"), "bold": _lit("true"),
            "fontColor": _color(SLATE_TEXT),
        }, "selector": {"id": "default"}}],
        "label": [{"properties": {
            "show": _lit("true"), "position": _lit("'aboveValue'"),
            "horizontalAlignment": _lit("'left'"), "textWrap": _lit("false"),
            "fontSize": _lit("8.5D"), "fontColor": _color(MUTED_TEXT),
        }, "selector": {"id": "default"}}],
    }
    if ref_measure:
        objs["referenceLabel"] = [{
            "properties": {"value": {"expr": _meas_field("KeyMeasures", ref_measure)}, "backgroundShow": _lit("false")},
            "selector": {"data": [{"dataViewWildcard": {"matchingOption": 0}}], "metadata": f"KeyMeasures.{measure}", "id": "ref1"},
        }]
        objs["referenceLabelTitle"] = [
            {"properties": {"show": _lit("false")}},
            {"properties": {"show": _lit("false")}, "selector": {"metadata": f"KeyMeasures.{measure}", "id": "ref1"}},
        ]
        objs["referenceLabelValue"] = [{
            "properties": {
                "show": _lit("true"), "valueFontSize": _lit("8D"), "valueBold": _lit("true"),
                "valueDisplayUnits": _lit("1D"), "valueFontColor": _color(accent_hex),
            },
            "selector": {"metadata": f"KeyMeasures.{measure}", "id": "ref1"},
        }]
        objs["referenceLabelLayout"] = [{"properties": {
            "arrangement": _lit("'rows'"), "horizontalAlignment": _lit("'left'"),
            "verticalAlignment": _lit("'middle'"), "labelSpace": _lit("0D"), "outerPadding": _lit("0D"),
        }, "selector": {"id": "default"}}]

    v = {
        "$schema": SCHEMA_VISUAL,
        "name": name,
        "position": _pos(x, y, w, h, z, z),
        "visual": {
            "visualType": "cardVisual",
            "query": {"queryState": {"Data": {"projections": [{
                "field": _meas_field("KeyMeasures", measure),
                "queryRef": f"KeyMeasures.{measure}",
                "displayName": label,
            }]}}},
            "objects": objs,
            "visualContainerObjects": {
                **_card_chrome(shadow=True, radius=8),
                "visualHeader": [{"properties": {"show": _lit("false")}}],
                "title": [{"properties": {"show": _lit("false")}}],
                "padding": [{"properties": {"top": _lit("4D"), "bottom": _lit("4D"), "left": _lit("12D"), "right": _lit("10D")}}],
            },
            "drillFilterOtherVisuals": True,
        },
    }
    if hidden:
        v["isHidden"] = True
    return v


def _make_button(
    name: str, x: int, y: int, w: int, h: int, label: str,
    link_type: str, bookmark_id: str | None = None, active: bool = False, z: int = 12,
) -> dict:
    link_props: dict = {"show": _lit("true"), "type": _lit(f"'{link_type}'")}
    if bookmark_id:
        link_props["bookmark"] = _lit(f"'{bookmark_id}'")
    fill_hex = TEAL if active else CARD_BG
    text_hex = "#FFFFFF" if active else SLATE_TEXT
    border_hex = TEAL if active else "#CBD5E1"
    return {
        "$schema": SCHEMA_VISUAL,
        "name": name,
        "position": _pos(x, y, w, h, z, z),
        "visual": {
            "visualType": "actionButton",
            "objects": {
                "icon": [{"properties": {"shapeType": _lit("'blank'")}, "selector": {"id": "default"}}],
                "text": [
                    {"properties": {"show": _lit("true")}},
                    {"properties": {"text": _lit(f"'{label}'"), "fontSize": _lit("8.5D"), "fontColor": _color(text_hex), "fontFamily": _lit("'Segoe UI Semibold'")}, "selector": {"id": "default"}},
                ],
                "fill": [
                    {"properties": {"show": _lit("true")}},
                    {"properties": {"fillColor": _color(fill_hex), "transparency": _lit("0D")}, "selector": {"id": "default"}},
                    {"properties": {"fillColor": _color(TEAL_DARK if active else "#ECFDF5"), "transparency": _lit("0D")}, "selector": {"id": "hover"}},
                ],
                "outline": [
                    {"properties": {"show": _lit("true")}},
                    {"properties": {"lineColor": _color(border_hex), "weight": _lit("1D"), "roundEdge": _lit("6D")}, "selector": {"id": "default"}},
                ],
            },
            "visualContainerObjects": {
                "background": [{"properties": {"show": _lit("false")}}],
                "border": [{"properties": {"show": _lit("false")}}],
                "dropShadow": [{"properties": {"show": _lit("false")}}],
                "visualHeader": [{"properties": {"show": _lit("false")}}],
                "title": [{"properties": {"show": _lit("false")}}],
                "visualLink": [{"properties": link_props}],
            },
        },
    }


def _make_chart(
    name: str, vtype: str, x: int, y: int, w: int, h: int, title: str, subtitle: str,
    query_state: dict, objects: dict | None = None, sort_def: dict | None = None,
    filters: list[dict] | None = None, z: int = 15, hidden: bool = False,
) -> dict:
    q: dict = {"queryState": query_state}
    if sort_def:
        q["sortDefinition"] = sort_def
    v: dict = {
        "$schema": SCHEMA_VISUAL,
        "name": name,
        "position": _pos(x, y, w, h, z, z),
        "visual": {
            "visualType": vtype,
            "query": q,
            "objects": objects or {},
            "visualContainerObjects": {
                **_card_chrome(shadow=True, radius=8),
                **_title_subtitle(title, subtitle),
                "visualHeader": [{"properties": {"show": _lit("true")}}],
                "padding": [{"properties": {"top": _lit("8D"), "bottom": _lit("8D"), "left": _lit("12D"), "right": _lit("12D")}}],
            },
            "drillFilterOtherVisuals": True,
        },
    }
    if filters:
        v["filterConfig"] = {"filters": filters}
    if hidden:
        v["isHidden"] = True
    return v


def _cat_in_filter(name: str, entity: str, prop: str, values: list[str | int | bool], locked: bool = False) -> dict:
    lit_vals = []
    for v in values:
        if isinstance(v, bool):
            lit_vals.append([{"Literal": {"Value": "true" if v else "false"}}])
        elif isinstance(v, int):
            lit_vals.append([{"Literal": {"Value": f"{v}L"}}])
        else:
            escaped = str(v).replace("'", "''")
            lit_vals.append([{"Literal": {"Value": f"'{escaped}'"}}])
    f: dict = {
        "name": name,
        "field": _col_field(entity, prop),
        "type": "Categorical",
        "filter": {
            "Version": 2,
            "From": [{"Name": "t", "Entity": entity, "Type": 0}],
            "Where": [{"Condition": {"In": {
                "Expressions": [{"Column": {"Expression": {"SourceRef": {"Source": "t"}}, "Property": prop}}],
                "Values": lit_vals,
            }}}],
        },
    }
    if locked:
        f["isLockedInViewMode"] = True
    return f


def _topn_filter(name: str, entity: str, cat_prop: str, meas_name: str, n: int) -> dict:
    return {
        "name": name,
        "field": _col_field(entity, cat_prop),
        "type": "TopN",
        "filter": {
            "Version": 2,
            "From": [
                {
                    "Name": "subquery",
                    "Expression": {
                        "Subquery": {
                            "Query": {
                                "Version": 2,
                                "From": [
                                    {"Name": "t", "Entity": entity, "Type": 0},
                                    {"Name": "m", "Entity": "KeyMeasures", "Type": 0},
                                ],
                                "Select": [
                                    {
                                        "Column": {
                                            "Expression": {"SourceRef": {"Source": "t"}},
                                            "Property": cat_prop,
                                        },
                                        "Name": "field",
                                    }
                                ],
                                "OrderBy": [
                                    {
                                        "Direction": 2,
                                        "Expression": {
                                            "Measure": {
                                                "Expression": {"SourceRef": {"Source": "m"}},
                                                "Property": meas_name,
                                            }
                                        },
                                    }
                                ],
                                "Top": n,
                            }
                        }
                    },
                    "Type": 2,
                },
                {"Name": "t", "Entity": entity, "Type": 0},
            ],
            "Where": [
                {
                    "Condition": {
                        "In": {
                            "Expressions": [
                                {
                                    "Column": {
                                        "Expression": {"SourceRef": {"Source": "t"}},
                                        "Property": cat_prop,
                                    }
                                }
                            ],
                            "Table": {"SourceRef": {"Source": "subquery"}},
                        }
                    }
                }
            ],
        },
    }


def _field_param_role(
    param_table: str,
    label_col: str,
    default_measure: str,
    sort_dir: str | None = None,
) -> dict:
    fp: dict = {
        "parameterExpr": _col_field(param_table, label_col),
        "index": 0,
        "length": 1,
    }
    if sort_dir:
        fp["sortDirection"] = sort_dir
    return {
        "projections": [
            {
                "field": _meas_field("KeyMeasures", default_measure),
                "queryRef": f"KeyMeasures.{default_measure}",
                "nativeQueryRef": default_measure,
            }
        ],
        "fieldParameters": [fp],
    }


# =============================================================================
# 4. BUILD ALL 7 PAGES + 8 BOOKMARKS
# =============================================================================

def _make_bookmark(bm_id: str, display_name: str, page_id: str, show_ids: list[str], hide_ids: list[str]) -> dict:
    containers = {}
    for vid in show_ids:
        containers[vid] = {"singleVisual": {}}
    for vid in hide_ids:
        containers[vid] = {"singleVisual": {"display": {"mode": "hidden"}}}
    return {
        "$schema": SCHEMA_BOOKMARK,
        "displayName": display_name,
        "name": bm_id,
        "options": {
            "targetVisualNames": show_ids + hide_ids,
            "suppressData": True,
        },
        "explorationState": {
            "version": "1.0",
            "activeSection": page_id,
            "sections": {page_id: {"visualContainers": containers}},
        },
    }


def _kpi_row(specs: list[tuple], y: int = KPI_Y, prefix: str = "k", hidden: bool = False) -> list[dict]:
    out = []
    for i, item in enumerate(specs):
        label, meas, ref, accent = item[:4]
        fs = item[4] if len(item) > 4 else "16D"
        x = CX + i * (KPI_W + GAP)
        out.append(_make_kpi(f"{prefix}{i+1}", x, y, KPI_W, KPI_H, label, meas, ref_measure=ref, accent_hex=accent, z=10 + i, hidden=hidden, font_size=fs))
    return out


def build_pages_and_bookmarks() -> None:
    pages_dir = R_DEF / "pages"
    if pages_dir.exists():
        shutil.rmtree(pages_dir)
    pages_dir.mkdir(parents=True)

    bookmarks_dir = R_DEF / "bookmarks"
    if bookmarks_dir.exists():
        shutil.rmtree(bookmarks_dir)
    bookmarks_dir.mkdir(parents=True)

    page_defs: list[tuple[str, dict, list[dict]]] = []
    bookmarks: list[dict] = []

    # ---- PAGE 1: SX Việt Nam (VN01–VN05 + Toggle Xếp hạng 63 tỉnh) ----
    p01_meta = {
        "$schema": SCHEMA_PAGE, "name": "p01", "displayName": "1. SX Việt Nam",
        "displayOption": "FitToPage", "width": 1280, "height": 720,
        "filterConfig": {"filters": [_cat_in_filter("p01_years", "CalendarYear", "Year", list(range(1990, 2025)))]},
    }
    p01_nat_ids = ["c_vn_main", "c_vn_donut", "c_vn_yoy", "s_vn_param", "b_p01_nat_on", "b_p01_prov_off"]
    p01_prov_ids = ["c_prov_top15", "c_prov_region", "c_prov_yield", "s_prov_season", "b_p01_nat_off", "b_p01_prov_on"]
    p01_visuals = (
        _make_sidebar("Sản xuất lúa Việt Nam", "Nguồn: NSO (V06.12–V06.24) · Chuột phải năm để Drill-through 63 tỉnh")
        + [
            _make_slicer("s_p01_year", 1072, 14, 192, 48, "CalendarYear", "Year", "Chọn năm"),
            _make_slicer("s_prov_season", 868, 14, 192, 48, "NSOProvincial", "season_label_vi", "Vụ lúa (tỉnh)", hidden=True),
        ]
        + _kpi_row([
            ("Sản lượng lúa (mới nhất)", "V2 VN Sản lượng năm mới nhất", "V2 VN Ref Sản lượng", TEAL),
            ("Diện tích gieo trồng", "V2 VN Diện tích năm mới nhất", "V2 VN Ref Diện tích", GOLD),
            ("Năng suất công bố", "V2 VN Năng suất năm mới nhất", "V2 VN Ref Năng suất", BLUE),
            ("Điều chỉnh sau đỉnh 2015", "V2 VN Điều chỉnh sau đỉnh (%)", "V2 VN Ref Đỉnh", BAD),
        ], prefix="p01_k")
        + [
            # Control strip: Field Parameter pills (left) + Bookmark toggle (right)
            _make_slicer("s_vn_param", CX, CTRL_Y, 440, CTRL_H, "ParamVNMetric", "Chỉ số VN", "Chỉ số", mode="Basic", single_select=True, z=12),
            _make_button("b_p01_nat_on", 996, CTRL_Y, 128, CTRL_H, "Toàn quốc", "Bookmark", "bm_p01_national", active=True),
            _make_button("b_p01_prov_off", 1130, CTRL_Y, 134, CTRL_H, "Xếp hạng tỉnh", "Bookmark", "bm_p01_provincial", active=False),
            _make_button("b_p01_nat_off", 996, CTRL_Y, 128, CTRL_H, "Toàn quốc", "Bookmark", "bm_p01_national", active=False),
            _make_button("b_p01_prov_on", 1130, CTRL_Y, 134, CTRL_H, "Xếp hạng tỉnh", "Bookmark", "bm_p01_provincial", active=True),
            # Default National View
            _make_chart(
                "c_vn_main", "clusteredColumnChart", CX, ROW1_Y, 690, ROW1_H,
                "Xu hướng lúa Việt Nam theo năm", "Chuyển Sản lượng / Diện tích / Năng suất ở thanh trên · Chuột phải → 63 tỉnh",
                {
                    "Category": {"projections": [{"field": _col_field("CalendarYear", "Year"), "queryRef": "CalendarYear.Year", "active": True, "displayName": "Năm"}]},
                    "Y": _field_param_role("ParamVNMetric", "Chỉ số VN", "V2 VN Sản lượng (tấn)"),
                },
                objects={"dataPoint": [{"properties": {"fill": _color(TEAL)}}], "legend": [{"properties": {"show": _lit("false")}}]},
            ),
            _make_chart(
                "c_vn_donut", "donutChart", CX + 690 + GAP, ROW1_Y, 378, ROW1_H,
                "Cơ cấu 3 vụ lúa chính", "V06.12 · Đông xuân dẫn đầu 20,33 tr tấn (2024)",
                {
                    "Category": {"projections": [{"field": _col_field("NSOSeasonal", "season_label_vi"), "queryRef": "NSOSeasonal.season_label_vi", "active": True, "displayName": "Vụ"}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 VN Sản lượng mùa vụ (năm mới nhất)"), "queryRef": "KeyMeasures.V2 VN Sản lượng mùa vụ (năm mới nhất)", "displayName": "Sản lượng"}]},
                },
                objects={"legend": [{"properties": {"show": _lit("true"), "position": _lit("'Bottom'")}}]},
            ),
            _make_chart(
                "c_vn_yoy", "clusteredColumnChart", CX, ROW2_Y, CW, ROW2_H,
                "Tốc độ tăng trưởng sản lượng hàng năm (YoY %)", "Năm liền kề tuyệt đối · Đỉnh quan sát năm 2015 (45,09 triệu tấn)",
                {
                    "Category": {"projections": [{"field": _col_field("CalendarYear", "Year"), "queryRef": "CalendarYear.Year", "active": True, "displayName": "Năm"}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 VN Tăng trưởng YoY (%)"), "queryRef": "KeyMeasures.V2 VN Tăng trưởng YoY (%)", "displayName": "YoY %"}]},
                },
                objects={"dataPoint": [{"properties": {"fill": {"solid": {"color": {"expr": _meas_field("KeyMeasures", "V2 VN YoY Color")}}}}}], "legend": [{"properties": {"show": _lit("false")}}]},
            ),
            # Provincial Toggle View (initially hidden)
            _make_chart(
                "c_prov_top15", "clusteredBarChart", CX, ROW1_Y, 660, 494,
                "Top 15 tỉnh sản lượng lúa lớn nhất", "V06.15 · Cấp tỉnh/TP (trừ vùng kinh tế) · Năm đang chọn",
                {
                    "Category": {"projections": [{"field": _col_field("NSOProvincial", "province_name_vi"), "queryRef": "NSOProvincial.province_name_vi", "active": True, "displayName": "Tỉnh/TP"}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 Tỉnh Sản lượng năm mới nhất"), "queryRef": "KeyMeasures.V2 Tỉnh Sản lượng năm mới nhất", "displayName": "Sản lượng (tấn)"}]},
                },
                sort_def={"sort": [{"field": _meas_field("KeyMeasures", "V2 Tỉnh Sản lượng năm mới nhất"), "direction": "Descending"}]},
                filters=[
                    _cat_in_filter("p01_prov_lvl", "NSOProvincial", "geo_level", ["province"]),
                    _topn_filter("p01_prov_top15", "NSOProvincial", "province_name_vi", "V2 Tỉnh Sản lượng năm mới nhất", 15),
                ],
                objects={"dataPoint": [{"properties": {"fill": _color(TEAL)}}], "legend": [{"properties": {"show": _lit("false")}}]},
                hidden=True,
            ),
            _make_chart(
                "c_prov_region", "clusteredBarChart", CX + 660 + GAP, ROW1_Y, 408, ROW1_H,
                "Sản lượng theo 6 vùng kinh tế", "ĐBSCL giữ vai trò vựa lúa chủ lực cả nước",
                {
                    "Category": {"projections": [{"field": _col_field("NSOProvincial", "province_name_vi"), "queryRef": "NSOProvincial.province_name_vi", "active": True, "displayName": "Vùng"}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 Vùng Sản lượng năm mới nhất"), "queryRef": "KeyMeasures.V2 Vùng Sản lượng năm mới nhất", "displayName": "Sản lượng"}]},
                },
                sort_def={"sort": [{"field": _meas_field("KeyMeasures", "V2 Vùng Sản lượng năm mới nhất"), "direction": "Descending"}]},
                filters=[_cat_in_filter("p01_reg_lvl", "NSOProvincial", "geo_level", ["region"])],
                objects={"dataPoint": [{"properties": {"fill": _color(GOLD)}}], "legend": [{"properties": {"show": _lit("false")}}]},
                hidden=True,
            ),
            _make_chart(
                "c_prov_yield", "clusteredBarChart", CX + 660 + GAP, ROW2_Y, 408, ROW2_H,
                "Top 10 tỉnh năng suất cao nhất", "V06.14 · Đơn vị: kg/ha (không cộng gộp)",
                {
                    "Category": {"projections": [{"field": _col_field("NSOProvincial", "province_name_vi"), "queryRef": "NSOProvincial.province_name_vi", "active": True, "displayName": "Tỉnh/TP"}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 Tỉnh Năng suất năm mới nhất"), "queryRef": "KeyMeasures.V2 Tỉnh Năng suất năm mới nhất", "displayName": "Năng suất"}]},
                },
                sort_def={"sort": [{"field": _meas_field("KeyMeasures", "V2 Tỉnh Năng suất năm mới nhất"), "direction": "Descending"}]},
                filters=[
                    _cat_in_filter("p01_py_lvl", "NSOProvincial", "geo_level", ["province"]),
                    _topn_filter("p01_py_top10", "NSOProvincial", "province_name_vi", "V2 Tỉnh Năng suất năm mới nhất", 10),
                ],
                objects={"dataPoint": [{"properties": {"fill": _color(BLUE)}}], "legend": [{"properties": {"show": _lit("false")}}]},
                hidden=True,
            ),
        ]
    )
    # Fix initial hidden state of inactive toggle buttons
    for v in p01_visuals:
        if v["name"] in ("b_p01_nat_off", "b_p01_prov_on"):
            v["isHidden"] = True
    bookmarks.append(_make_bookmark("bm_p01_national", "P1: Toàn quốc", "p01", p01_nat_ids, p01_prov_ids))
    bookmarks.append(_make_bookmark("bm_p01_provincial", "P1: Xếp hạng tỉnh", "p01", p01_prov_ids, p01_nat_ids))
    page_defs.append(("p01", p01_meta, p01_visuals))

    # ---- PAGE 2: SX Quốc tế (FAO01–FAO03 + Mở rộng toàn cầu) ----
    p02_meta = {
        "$schema": SCHEMA_PAGE, "name": "p02", "displayName": "2. SX Quốc tế",
        "displayOption": "FitToPage", "width": 1280, "height": 720,
        "filterConfig": {"filters": [
            _cat_in_filter("p02_country_only", "FAO", "is_country_scope", [True]),
        ]},
    }
    p02_visuals = (
        _make_sidebar("Sản xuất lúa quốc tế", "Nguồn: FAOSTAT CPC 0113 (1961–2024) · Toàn bộ quốc gia từ Trino")
        + [
            _make_slicer("s_p02_core", 688, 14, 178, 48, "FAO", "is_core_asia_5", "Top 5 châu Á"),
            _make_slicer("s_p02_country", 878, 14, 210, 48, "FAO", "area_name_vi", "Quốc gia"),
            _make_slicer("s_p02_year", 1100, 14, 164, 48, "CalendarYear", "Year", "Chọn năm"),
        ]
        + _kpi_row([
            ("Sản lượng (mới nhất)", "V2 FAO Sản lượng năm mới nhất", "V2 FAO Ref Sản lượng", TEAL),
            ("Diện tích thu hoạch", "V2 FAO Diện tích năm mới nhất", "V2 FAO Ref Diện tích", GOLD),
            ("Năng suất gia quyền", "V2 FAO Năng suất gia quyền (năm mới nhất)", "V2 FAO Ref Năng suất", BLUE),
            ("Quốc gia dẫn đầu", "V2 FAO Nước dẫn đầu sản lượng", "V2 FAO Ref Nước dẫn đầu", TEAL_DARK),
        ], prefix="p02_k")
        + [
            _make_slicer("s_fao_param", CX, CTRL_Y, 440, CTRL_H, "ParamFAOMetric", "Chỉ số FAO", "Chỉ số", mode="Basic", single_select=True, z=12),
            _make_chart(
                "c_fao_rank", "clusteredBarChart", CX, ROW1_Y, 534, ROW1_H,
                "Xếp hạng các quốc gia", "Chuyển chỉ số ở thanh trên · Việt Nam tô xanh đậm",
                {
                    "Category": {"projections": [{"field": _col_field("FAO", "area_name_vi"), "queryRef": "FAO.area_name_vi", "active": True, "displayName": "Quốc gia"}]},
                    "Y": _field_param_role("ParamFAOMetric", "Chỉ số FAO", "V2 FAO Năng suất gia quyền", sort_dir="Descending"),
                },
                objects={"dataPoint": [{"properties": {"fill": {"solid": {"color": {"expr": _meas_field("KeyMeasures", "V2 FAO Highlight Color")}}}}}], "legend": [{"properties": {"show": _lit("false")}}]},
            ),
            _make_chart(
                "c_fao_scatter", "scatterChart", CX + 534 + GAP, ROW1_Y, 534, ROW1_H,
                "Định vị Diện tích – Năng suất – Sản lượng", "Kích thước bong bóng = Sản lượng tại năm đang chọn",
                {
                    "Category": {"projections": [{"field": _col_field("FAO", "area_name_vi"), "queryRef": "FAO.area_name_vi", "active": True}]},
                    "Series": {"projections": [{"field": _col_field("FAO", "area_name_vi"), "queryRef": "FAO.area_name_vi"}]},
                    "X": {"projections": [{"field": _meas_field("KeyMeasures", "V2 FAO Diện tích năm mới nhất"), "queryRef": "KeyMeasures.V2 FAO Diện tích năm mới nhất", "displayName": "Diện tích (ha)"}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 FAO Năng suất gia quyền (năm mới nhất)"), "queryRef": "KeyMeasures.V2 FAO Năng suất gia quyền (năm mới nhất)", "displayName": "Năng suất (kg/ha)"}]},
                    "Size": {"projections": [{"field": _meas_field("KeyMeasures", "V2 FAO Sản lượng năm mới nhất"), "queryRef": "KeyMeasures.V2 FAO Sản lượng năm mới nhất", "displayName": "Sản lượng"}]},
                },
            ),
            _make_chart(
                "c_fao_trend", "lineChart", CX, ROW2_Y, CW, ROW2_H,
                "Tiến trình lịch sử 1961–2024", "Tỷ số tổng sản lượng / tổng diện tích cặp (không AVG năng suất)",
                {
                    "Category": {"projections": [{"field": _col_field("CalendarYear", "Year"), "queryRef": "CalendarYear.Year", "active": True, "displayName": "Năm"}]},
                    "Series": {"projections": [{"field": _col_field("FAO", "area_name_vi"), "queryRef": "FAO.area_name_vi"}]},
                    "Y": _field_param_role("ParamFAOMetric", "Chỉ số FAO", "V2 FAO Năng suất gia quyền"),
                },
            ),
        ]
    )
    page_defs.append(("p02", p02_meta, p02_visuals))

    # ---- PAGE 3: Cung và cầu (SUA01–02, PSD01–02) ----
    p03_meta = {
        "$schema": SCHEMA_PAGE, "name": "p03", "displayName": "3. Cung và cầu",
        "displayOption": "FitToPage", "width": 1280, "height": 720,
    }
    p03_sua_comp = ["c_sua_bar", "b_sua_c_on", "b_sua_t_off"]
    p03_sua_trend = ["c_sua_line", "b_sua_c_off", "b_sua_t_on"]
    p03_psd_bal = ["c_psd_bal", "b_psd_b_on", "b_psd_tr_off"]
    p03_psd_tr = ["c_psd_trade", "b_psd_b_off", "b_psd_tr_on"]
    p03_visuals = (
        _make_sidebar("Cung cầu & Tồn kho", "Tách đúng đơn vị thời gian: Trái FAOSTAT SUA · Phải USDA PSD")
        + [
            _make_slicer("s_p03_sua", 868, 14, 192, 48, "SUA", "year", "Năm SUA (lịch dương)"),
            _make_slicer("s_p03_psd", 1072, 14, 192, 48, "PSD", "market_year", "Niên vụ USDA PSD"),
        ]
        + _kpi_row([
            ("SUA · Tiêu dùng lương thực", "V2 SUA Tiêu dùng lương thực (năm mới nhất)", "V2 SUA Ref Tiêu dùng", TEAL),
            ("SUA · Tồn kho đầu kỳ", "V2 SUA Tồn kho đầu kỳ (năm mới nhất)", "V2 SUA Ref Tồn kho", GOLD),
            ("PSD · Tồn kho cuối kỳ", "V2 PSD Tồn kho cuối kỳ (năm mới nhất)", "V2 PSD Ref Tồn kho", BLUE),
            ("PSD · Stocks-to-Use", "V2 PSD Stocks-to-Use (năm mới nhất %)", "V2 PSD Ref Niên vụ", TEAL_DARK),
        ], prefix="p03_k")
        + [
            _make_button("b_sua_c_on", CX, CTRL_Y, 146, CTRL_H, "Cơ cấu 12 chỉ tiêu", "Bookmark", "bm_p03_sua_comp", active=True),
            _make_button("b_sua_t_off", CX + 152, CTRL_Y, 150, CTRL_H, "Xu hướng 2010–2023", "Bookmark", "bm_p03_sua_trend", active=False),
            _make_button("b_sua_c_off", CX, CTRL_Y, 146, CTRL_H, "Cơ cấu 12 chỉ tiêu", "Bookmark", "bm_p03_sua_comp", active=False),
            _make_button("b_sua_t_on", CX + 152, CTRL_Y, 150, CTRL_H, "Xu hướng 2010–2023", "Bookmark", "bm_p03_sua_trend", active=True),

            _make_button("b_psd_b_on", CX + 480 + GAP, CTRL_Y, 168, CTRL_H, "Cân đối SL–TD–TK", "Bookmark", "bm_p03_psd_bal", active=True),
            _make_button("b_psd_tr_off", CX + 480 + GAP + 174, CTRL_Y, 146, CTRL_H, "Xuất – Nhập khẩu", "Bookmark", "bm_p03_psd_trade", active=False),
            _make_button("b_psd_b_off", CX + 480 + GAP, CTRL_Y, 168, CTRL_H, "Cân đối SL–TD–TK", "Bookmark", "bm_p03_psd_bal", active=False),
            _make_button("b_psd_tr_on", CX + 480 + GAP + 174, CTRL_Y, 146, CTRL_H, "Xuất – Nhập khẩu", "Bookmark", "bm_p03_psd_trade", active=True),

            _make_chart(
                "c_sua_bar", "clusteredBarChart", CX, ROW1_Y, 480, 494,
                "12 thành phần cân đối gạo VN (SUA)", "FAOSTAT · Năm đang chọn · Đơn vị: tấn (giữ dấu âm/dương)",
                {
                    "Category": {"projections": [{"field": _col_field("SUA", "metric_vi"), "queryRef": "SUA.metric_vi", "active": True}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 SUA Giá trị năm mới nhất"), "queryRef": "KeyMeasures.V2 SUA Giá trị năm mới nhất"}]},
                },
                objects={"dataPoint": [{"properties": {"fill": {"solid": {"color": {"expr": _meas_field("KeyMeasures", "V2 SUA Bar Color")}}}}}], "legend": [{"properties": {"show": _lit("false")}}]},
            ),
            _make_chart(
                "c_sua_line", "lineChart", CX, ROW1_Y, 480, 494,
                "Xu hướng Lương thực & Tồn kho đầu kỳ", "SUA01 (−1,51%) & SUA02 (+3,31%) giai đoạn 2010–2023",
                {
                    "Category": {"projections": [{"field": _col_field("SUA", "year"), "queryRef": "SUA.year", "active": True}]},
                    "Y": {"projections": [
                        {"field": _meas_field("KeyMeasures", "V2 SUA Tiêu dùng theo năm"), "queryRef": "KeyMeasures.V2 SUA Tiêu dùng theo năm", "displayName": "Tiêu dùng lương thực"},
                        {"field": _meas_field("KeyMeasures", "V2 SUA Tồn kho đầu kỳ theo năm"), "queryRef": "KeyMeasures.V2 SUA Tồn kho đầu kỳ theo năm", "displayName": "Tồn kho đầu kỳ"},
                    ]},
                },
                hidden=True,
            ),
            _make_chart(
                "c_psd_bal", "clusteredColumnChart", CX + 480 + GAP, ROW1_Y, 588, ROW1_H,
                "Sản lượng, Tiêu dùng & Tồn kho cuối kỳ (PSD)", "PSD01 (−0,65%) & PSD02 (+18,34%) · MY 2010–2025",
                {
                    "Category": {"projections": [{"field": _col_field("PSD", "crop_year"), "queryRef": "PSD.crop_year", "active": True}]},
                    "Y": {"projections": [
                        {"field": _meas_field("KeyMeasures", "V2 PSD Sản lượng theo năm"), "queryRef": "KeyMeasures.V2 PSD Sản lượng theo năm", "displayName": "Sản xuất"},
                        {"field": _meas_field("KeyMeasures", "V2 PSD Tiêu dùng theo năm"), "queryRef": "KeyMeasures.V2 PSD Tiêu dùng theo năm", "displayName": "Tiêu dùng nội địa"},
                        {"field": _meas_field("KeyMeasures", "V2 PSD Tồn kho theo năm"), "queryRef": "KeyMeasures.V2 PSD Tồn kho theo năm", "displayName": "Tồn kho cuối kỳ"},
                    ]},
                },
                filters=[_cat_in_filter("p03_psd_bal_yr", "PSD", "market_year", list(range(2010, 2026)))],
            ),
            _make_chart(
                "c_psd_trade", "clusteredColumnChart", CX + 480 + GAP, ROW1_Y, 588, ROW1_H,
                "Cán cân Xuất khẩu & Nhập khẩu (USDA PSD)", "Niên vụ MY 2015–2025 · Đơn vị: tấn gạo xay xát",
                {
                    "Category": {"projections": [{"field": _col_field("PSD", "crop_year"), "queryRef": "PSD.crop_year", "active": True}]},
                    "Series": {"projections": [{"field": _col_field("PSD", "attribute_vi"), "queryRef": "PSD.attribute_vi"}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 PSD Giá trị (tấn)"), "queryRef": "KeyMeasures.V2 PSD Giá trị (tấn)"}]},
                },
                filters=[
                    _cat_in_filter("p03_psd_tr_yr", "PSD", "market_year", list(range(2015, 2026))),
                    _cat_in_filter("p03_psd_tr_attr", "PSD", "attribute", ["Exports", "Imports"]),
                ],
                hidden=True,
            ),
            _make_chart(
                "c_psd_stu", "areaChart", CX + 480 + GAP, ROW2_Y, 588, ROW2_H,
                "Tỷ lệ Tồn kho cuối kỳ / Tiêu dùng (Stocks-to-Use %)", "Đo lường đệm an ninh lương thực theo niên vụ 2010–2025",
                {
                    "Category": {"projections": [{"field": _col_field("PSD", "crop_year"), "queryRef": "PSD.crop_year", "active": True}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 PSD Stocks-to-Use theo năm (%)"), "queryRef": "KeyMeasures.V2 PSD Stocks-to-Use theo năm (%)", "displayName": "Stocks-to-Use %"}]},
                },
                filters=[_cat_in_filter("p03_stu_yr", "PSD", "market_year", list(range(2010, 2026)))],
                objects={"dataPoint": [{"properties": {"fill": _color(TEAL)}}], "legend": [{"properties": {"show": _lit("false")}}]},
            ),
        ]
    )
    for v in p03_visuals:
        if v["name"] in ("b_sua_c_off", "b_sua_t_on", "b_psd_b_off", "b_psd_tr_on"):
            v["isHidden"] = True
    bookmarks.extend([
        _make_bookmark("bm_p03_sua_comp", "P3: SUA Cơ cấu", "p03", p03_sua_comp, p03_sua_trend),
        _make_bookmark("bm_p03_sua_trend", "P3: SUA Xu hướng", "p03", p03_sua_trend, p03_sua_comp),
        _make_bookmark("bm_p03_psd_bal", "P3: PSD Cân đối", "p03", p03_psd_bal, p03_psd_tr),
        _make_bookmark("bm_p03_psd_trade", "P3: PSD XNK", "p03", p03_psd_tr, p03_psd_bal),
    ])
    page_defs.append(("p03", p03_meta, p03_visuals))

    # ---- PAGE 4: Giá lúa gạo (PR01–PR03 + Toàn bộ ĐBSCL & Vật tư WB) ----
    p04_meta = {
        "$schema": SCHEMA_PAGE, "name": "p04", "displayName": "4. Giá lúa gạo",
        "displayOption": "FitToPage", "width": 1280, "height": 720,
    }
    p04_bar_ids = ["c_vn_bar", "b_p04_bar_on", "b_p04_line_off"]
    p04_line_ids = ["c_vn_line", "b_p04_bar_off", "b_p04_line_on"]
    p04_visuals = (
        _make_sidebar("Biến động giá lúa gạo", "World Bank (Gạo + Vật tư) · USDA FOB · Nội địa ĐBSCL")
        + [
            _make_slicer("s_p04_grp", 666, 14, 142, 48, "WB", "series_group", "Nhóm WB"),
            _make_slicer("s_p04_wb", 816, 14, 148, 48, "WB", "series_name_vi", "Chuỗi giá WB"),
            _make_slicer("s_p04_mkt", 972, 14, 138, 48, "VNQuote", "market", "Tỉnh ĐBSCL"),
            _make_slicer("s_p04_cmd", 1118, 14, 146, 48, "VNQuote", "commodity", "Giống lúa"),
        ]
        + _kpi_row([
            ("WB · Đỉnh giá lịch sử", "V2 WB Tháng giá cao nhất", "V2 WB Ref Tháng cao nhất", BAD),
            ("WB · Đáy giá lịch sử", "V2 WB Tháng giá thấp nhất", "V2 WB Ref Tháng thấp nhất", GOOD),
            ("WB · Đỉnh rủi ro 12T", "V2 WB Max Volatility 12M (%)", "V2 WB Ref Volatility", GOLD),
            ("Nội địa · Biên độ giá", "V2 VN Biên độ giá (VND/kg)", "V2 VN Ref Biên độ", TEAL, "14D"),
        ], prefix="p04_k")
        + [
            _make_button("b_p04_bar_on", 974, CTRL_Y, 142, CTRL_H, "So sánh ĐBSCL", "Bookmark", "bm_p04_vn_bar", active=True),
            _make_button("b_p04_line_off", 1122, CTRL_Y, 142, CTRL_H, "Diễn biến ngày", "Bookmark", "bm_p04_vn_line", active=False),
            _make_button("b_p04_bar_off", 974, CTRL_Y, 142, CTRL_H, "So sánh ĐBSCL", "Bookmark", "bm_p04_vn_bar", active=False),
            _make_button("b_p04_line_on", 1122, CTRL_Y, 142, CTRL_H, "Diễn biến ngày", "Bookmark", "bm_p04_vn_line", active=True),

            _make_chart(
                "c_wb_price", "lineChart", CX, ROW1_Y, 534, ROW1_H,
                "Giá gạo & vật tư thế giới (WB)", "2000–2025 · Đơn vị: USD/tấn (bộ lọc Nhóm WB mở phân bón/dầu)",
                {
                    "Category": {"projections": [{"field": _col_field("BenchmarkMonth", "Date"), "queryRef": "BenchmarkMonth.Date", "active": True}]},
                    "Series": {"projections": [{"field": _col_field("WB", "series_name_vi"), "queryRef": "WB.series_name_vi"}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 WB Giá TB (USD/t)"), "queryRef": "KeyMeasures.V2 WB Giá TB (USD/t)"}]},
                },
                filters=[_cat_in_filter("p04_wb_grp_def", "WB", "series_group", ["Gạo chuẩn quốc tế"])],
            ),
            _make_chart(
                "c_wb_vol", "areaChart", CX + 534 + GAP, ROW1_Y, 534, ROW1_H,
                "Rủi ro biến động giá trượt 12 tháng (%)", "PR02 · Đỉnh 17,47% tháng 01/2009 sau khủng hoảng 2008",
                {
                    "Category": {"projections": [{"field": _col_field("BenchmarkMonth", "Date"), "queryRef": "BenchmarkMonth.Date", "active": True}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 WB Volatility 12M (%)"), "queryRef": "KeyMeasures.V2 WB Volatility 12M (%)"}]},
                },
                filters=[_cat_in_filter("p04_vol_s", "WB", "series_code", ["rice_thai_5"])],
                objects={"dataPoint": [{"properties": {"fill": _color(GOLD)}}], "legend": [{"properties": {"show": _lit("false")}}]},
            ),
            _make_chart(
                "c_usda_fob", "clusteredBarChart", CX, ROW2_Y, 534, ROW2_H,
                "Giá xuất khẩu FOB gạo 5% tấm (USDA)", "Đối sánh 4 nước năm mới nhất · Việt Nam tô xanh đậm",
                {
                    "Category": {"projections": [{"field": _col_field("USDAPrice", "location_vi"), "queryRef": "USDAPrice.location_vi", "active": True}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 USDA Giá FOB 5% TB (USD/t)"), "queryRef": "KeyMeasures.V2 USDA Giá FOB 5% TB (USD/t)"}]},
                },
                objects={"dataPoint": [{"properties": {"fill": {"solid": {"color": {"expr": _meas_field("KeyMeasures", "V2 USDA Highlight Color")}}}}}], "legend": [{"properties": {"show": _lit("false")}}]},
            ),
            _make_chart(
                "c_vn_bar", "clusteredBarChart", CX + 534 + GAP, ROW2_Y, 534, ROW2_H,
                "Giá thu mua nội địa theo tỉnh ĐBSCL", "Toàn bộ tỉnh & giống từ Trino (không còn trần 5.000 dòng)",
                {
                    "Category": {"projections": [{"field": _col_field("VNQuote", "market"), "queryRef": "VNQuote.market", "active": True}]},
                    "Series": {"projections": [{"field": _col_field("VNQuote", "commodity"), "queryRef": "VNQuote.commodity"}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 VN Giá thu mua TB (VND/kg)"), "queryRef": "KeyMeasures.V2 VN Giá thu mua TB (VND/kg)"}]},
                },
            ),
            _make_chart(
                "c_vn_line", "lineChart", CX + 534 + GAP, ROW2_Y, 534, ROW2_H,
                "Diễn biến giá lúa nội địa theo ngày", "PR03 · Lọc An Giang + IR 50404 thấy biên 4.500–9.400 VND/kg",
                {
                    "Category": {"projections": [{"field": _col_field("QuoteDate", "Date"), "queryRef": "QuoteDate.Date", "active": True}]},
                    "Series": {"projections": [{"field": _col_field("VNQuote", "market"), "queryRef": "VNQuote.market"}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 VN Giá ngày (VND/kg)"), "queryRef": "KeyMeasures.V2 VN Giá ngày (VND/kg)"}]},
                },
                hidden=True,
            ),
        ]
    )
    for v in p04_visuals:
        if v["name"] in ("b_p04_bar_off", "b_p04_line_on"):
            v["isHidden"] = True
    bookmarks.extend([
        _make_bookmark("bm_p04_vn_bar", "P4: So sánh ĐBSCL", "p04", p04_bar_ids, p04_line_ids),
        _make_bookmark("bm_p04_vn_line", "P4: Diễn biến ngày", "p04", p04_line_ids, p04_bar_ids),
    ])
    page_defs.append(("p04", p04_meta, p04_visuals))

    # ---- PAGE 5: Thương mại (TR01–TR04 + Toàn bộ đối tác & Xuất/Nhập) ----
    p05_meta = {
        "$schema": SCHEMA_PAGE, "name": "p05", "displayName": "5. Thương mại",
        "displayOption": "FitToPage", "width": 1280, "height": 720,
        "filterConfig": {"filters": [
            _cat_in_filter("p05_dir", "Trade", "direction", ["export"]),
            _cat_in_filter("p05_core7", "Trade", "is_core_7_partners", [True]),
            _cat_in_filter("p05_yrs", "CalendarYear", "Year", list(range(2019, 2024))),
        ]},
    }
    p05_visuals = (
        _make_sidebar("Thương mại song phương", "FAOSTAT CPC 23161.02 · Mở khóa toàn bộ đối tác, 1986–2024 & XNK")
        + [
            _make_slicer("s_p05_dir", 688, 14, 166, 48, "Trade", "direction_vi", "Chiều thương mại"),
            _make_slicer("s_p05_partner", 866, 14, 222, 48, "Trade", "partner_name_vi", "Đối tác"),
            _make_slicer("s_p05_year", 1100, 14, 164, 48, "CalendarYear", "Year", "Chọn năm"),
        ]
        + _kpi_row([
            ("Tổng khối lượng", "V2 TM Tổng khối lượng XK (tấn)", "V2 TM Ref Giai đoạn", TEAL),
            ("Tổng kim ngạch", "V2 TM Tổng kim ngạch XK (USD)", "V2 TM Ref Giai đoạn", GOLD),
            ("Đơn giá gia quyền", "V2 TM Đơn giá XK gia quyền (USD/t)", "Trade Unit Value Ref", BLUE),
            ("Đối tác số 1", "V2 TM Đối tác số 1", "V2 TM Ref Top1", TEAL_DARK),
        ], prefix="p05_k")
        + [
            _make_slicer("s_tm_param", CX, CTRL_Y, 440, CTRL_H, "ParamTradeMetric", "Chỉ số TM", "Chỉ số", mode="Basic", single_select=True, z=12),
            _make_chart(
                "c_tm_bar", "clusteredBarChart", CX, ROW1_Y, 534, ROW1_H,
                "Xếp hạng khối lượng theo thị trường", "Bỏ lọc Top 7 ở Filter pane để xem toàn bộ đối tác thế giới",
                {
                    "Category": {"projections": [{"field": _col_field("Trade", "partner_name_vi"), "queryRef": "Trade.partner_name_vi", "active": True}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 TM Tổng khối lượng XK (tấn)"), "queryRef": "KeyMeasures.V2 TM Tổng khối lượng XK (tấn)"}]},
                },
                sort_def={"sort": [{"field": _meas_field("KeyMeasures", "V2 TM Tổng khối lượng XK (tấn)"), "direction": "Descending"}]},
                objects={"dataPoint": [{"properties": {"fill": _color(TEAL)}}], "legend": [{"properties": {"show": _lit("false")}}]},
            ),
            _make_chart(
                "c_tm_year", "clusteredColumnChart", CX + 534 + GAP, ROW1_Y, 534, ROW1_H,
                "Diễn biến thương mại theo năm", "Chuyển Kim ngạch / Khối lượng / Đơn giá ở thanh trên",
                {
                    "Category": {"projections": [{"field": _col_field("CalendarYear", "Year"), "queryRef": "CalendarYear.Year", "active": True}]},
                    "Y": _field_param_role("ParamTradeMetric", "Chỉ số TM", "V2 TM Tổng kim ngạch XK (USD)"),
                },
                objects={"dataPoint": [{"properties": {"fill": _color(GOLD)}}], "legend": [{"properties": {"show": _lit("false")}}]},
            ),
            _make_chart(
                "c_tm_tbl", "tableEx", CX, ROW2_Y, CW, ROW2_H,
                "Chi tiết đối tác & tăng trưởng đầu–cuối (TR01–TR04)", "Tự tính % thay đổi lượng và đơn giá theo đúng giai đoạn năm đang chọn",
                {
                    "Values": {"projections": [
                        {"field": _col_field("Trade", "partner_name_vi"), "queryRef": "Trade.partner_name_vi", "active": True, "displayName": "Đối tác"},
                        {"field": _meas_field("KeyMeasures", "V2 TM Tổng khối lượng XK (tấn)"), "queryRef": "KeyMeasures.V2 TM Tổng khối lượng XK (tấn)", "active": True, "displayName": "Khối lượng (tấn)"},
                        {"field": _meas_field("KeyMeasures", "V2 TM Tổng kim ngạch XK (USD)"), "queryRef": "KeyMeasures.V2 TM Tổng kim ngạch XK (USD)", "active": True, "displayName": "Kim ngạch (USD)"},
                        {"field": _meas_field("KeyMeasures", "V2 TM Tỷ trọng kim ngạch (%)"), "queryRef": "KeyMeasures.V2 TM Tỷ trọng kim ngạch (%)", "active": True, "displayName": "Tỷ trọng (%)"},
                        {"field": _meas_field("KeyMeasures", "V2 TM Đơn giá XK gia quyền (USD/t)"), "queryRef": "KeyMeasures.V2 TM Đơn giá XK gia quyền (USD/t)", "active": True, "displayName": "Đơn giá (USD/t)"},
                        {"field": _meas_field("KeyMeasures", "V2 TM Tăng trưởng khối lượng (%)"), "queryRef": "KeyMeasures.V2 TM Tăng trưởng khối lượng (%)", "active": True, "displayName": "% Tăng lượng"},
                        {"field": _meas_field("KeyMeasures", "V2 TM Tăng trưởng đơn giá (%)"), "queryRef": "KeyMeasures.V2 TM Tăng trưởng đơn giá (%)", "active": True, "displayName": "% Tăng đơn giá"},
                    ]}
                },
                sort_def={"sort": [{"field": _meas_field("KeyMeasures", "V2 TM Tổng kim ngạch XK (USD)"), "direction": "Descending"}]},
            ),
        ]
    )
    page_defs.append(("p05", p05_meta, p05_visuals))

    # ---- PAGE 6: Dự báo giá gạo (1 bước ↔ Đa bước 1–6T & Dự báo 01–06/2026) ----
    p06_meta = {
        "$schema": SCHEMA_PAGE, "name": "p06", "displayName": "6. Dự báo giá gạo",
        "displayOption": "FitToPage", "width": 1280, "height": 720,
    }
    p06_s1_ids = ["s_p06_model", "s_p06_period", "p06_k1", "p06_k2", "p06_k3", "p06_k4", "c_fc_1line", "c_fc_1bar", "c_fc_1tbl", "b_p06_s1_on", "b_p06_mh_off"]
    p06_mh_ids = ["s_p06_strat", "s_p06_mh_mod", "p06_mk1", "p06_mk2", "p06_mk3", "p06_mk4", "c_fc_2026", "c_fc_hmap", "c_fc_dvr", "b_p06_s1_off", "b_p06_mh_on"]
    p06_visuals = (
        _make_sidebar("Dự báo giá gạo VN 5%", "Nguồn: iceberg.bi_serving.forecast_* · 5 mô hình · DQ19 Verified")
        + [
            _make_slicer("s_p06_model", 868, 14, 192, 48, "ForecastPredictions", "model_label_vi", "Mô hình (biểu đồ)"),
            _make_slicer("s_p06_period", 1072, 14, 192, 48, "ForecastMetrics", "eval_period_vi", "Giai đoạn đánh giá"),
            _make_slicer("s_p06_strat", 868, 14, 192, 48, "ForecastFuture2026", "strategy_vi", "Chiến lược dự báo", hidden=True),
            _make_slicer("s_p06_mh_mod", 1072, 14, 192, 48, "ForecastFuture2026", "model_label_vi", "Mô hình (2026)", hidden=True),
        ]
        # 1-step KPI row
        + _kpi_row([
            ("Mô hình tốt nhất", "V2 DB Mô hình tốt nhất", None, TEAL, "14D"),
            ("MAPE tốt nhất", "V2 DB MAPE tốt nhất", None, GOOD),
            ("MAE tốt nhất", "V2 DB MAE tốt nhất", None, GOLD),
            ("RMSE tốt nhất", "V2 DB RMSE tốt nhất", None, BLUE),
        ], prefix="p06_k")
        # Multi-horizon & 2026 KPI row (initially hidden)
        + _kpi_row([
            ("Dự báo TB 01–06/2026", "V2 DB 2026 Giá TB 6T", "V2 DB 2026 Ref Khoảng 95%", TEAL),
            ("MAPE chân trời h=3", "V2 DB MH MAPE h=3", "V2 DB MH Ref h=6", BLUE),
            ("Direct vs Recursive", "V2 DB Direct Win Rate", "V2 DB Direct Win Ref", GOLD, "15D"),
            ("Biên độ tin cậy 95%", "V2 DB 2026 Cận trên 95%", None, TEAL_DARK),
        ], prefix="p06_mk", hidden=True)
        + [
            _make_button("b_p06_s1_on", CX, CTRL_Y, 180, CTRL_H, "1 bước (2023–2025)", "Bookmark", "bm_p06_step1", active=True),
            _make_button("b_p06_mh_off", CX + 186, CTRL_Y, 232, CTRL_H, "Đa bước & Dự báo 01–06/2026", "Bookmark", "bm_p06_mh2026", active=False),
            _make_button("b_p06_s1_off", CX, CTRL_Y, 180, CTRL_H, "1 bước (2023–2025)", "Bookmark", "bm_p06_step1", active=False),
            _make_button("b_p06_mh_on", CX + 186, CTRL_Y, 232, CTRL_H, "Đa bước & Dự báo 01–06/2026", "Bookmark", "bm_p06_mh2026", active=True),

            # 1-step View
            _make_chart(
                "c_fc_1line", "lineChart", CX, ROW1_Y, CW, ROW1_H,
                "Giá thực tế vs Dự báo 1 bước (2023–2025)", "SARIMAX Ngoại sinh hạng 1 toàn kỳ (MAE 11,21 USD/t · MAPE 2,24%)",
                {
                    "Category": {"projections": [{"field": _col_field("ForecastPredictions", "month_date"), "queryRef": "ForecastPredictions.month_date", "active": True}]},
                    "Y": {"projections": [
                        {"field": _meas_field("KeyMeasures", "V2 DB Giá thực tế (USD/t)"), "queryRef": "KeyMeasures.V2 DB Giá thực tế (USD/t)", "displayName": "Thực tế"},
                        {"field": _meas_field("KeyMeasures", "V2 DB Dự báo - SARIMAX Ngoại sinh"), "queryRef": "KeyMeasures.V2 DB Dự báo - SARIMAX Ngoại sinh", "displayName": "SARIMAX Ngoại sinh"},
                        {"field": _meas_field("KeyMeasures", "V2 DB Dự báo - XGBoost Đối thủ"), "queryRef": "KeyMeasures.V2 DB Dự báo - XGBoost Đối thủ", "displayName": "XGBoost Đối thủ"},
                        {"field": _meas_field("KeyMeasures", "V2 DB Dự báo - Naive"), "queryRef": "KeyMeasures.V2 DB Dự báo - Naive", "displayName": "Naive"},
                        {"field": _meas_field("KeyMeasures", "V2 DB Dự báo - SARIMA"), "queryRef": "KeyMeasures.V2 DB Dự báo - SARIMA", "displayName": "SARIMA"},
                        {"field": _meas_field("KeyMeasures", "V2 DB Dự báo - XGBoost Cơ bản"), "queryRef": "KeyMeasures.V2 DB Dự báo - XGBoost Cơ bản", "displayName": "XGBoost Cơ bản"},
                    ]},
                },
                objects={"dataPoint": [{"properties": {"fill": _color(SLATE_TEXT)}, "selector": {"metadata": "KeyMeasures.V2 DB Giá thực tế (USD/t)"}}]},
            ),
            _make_chart(
                "c_fc_1bar", "clusteredBarChart", CX, ROW2_Y, 468, ROW2_H,
                "So sánh sai số MAPE (%) giữa 5 mô hình", "Thấp hơn là chính xác hơn",
                {
                    "Category": {"projections": [{"field": _col_field("ForecastMetrics", "model_label_vi"), "queryRef": "ForecastMetrics.model_label_vi", "active": True}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 DB MAPE TB (%)"), "queryRef": "KeyMeasures.V2 DB MAPE TB (%)"}]},
                },
                sort_def={"sort": [{"field": _meas_field("KeyMeasures", "V2 DB MAPE TB (%)"), "direction": "Ascending"}]},
                objects={"dataPoint": [{"properties": {"fill": _color(TEAL)}}], "legend": [{"properties": {"show": _lit("false")}}]},
            ),
            _make_chart(
                "c_fc_1tbl", "tableEx", CX + 468 + GAP, ROW2_Y, 600, ROW2_H,
                "Bảng tổng hợp chỉ số 5 mô hình (1 bước)", "Gồm toàn kỳ 2023–2025, cú sốc 2023 và điều chỉnh 2024–2025",
                {
                    "Values": {"projections": [
                        {"field": _col_field("ForecastMetrics", "model_label_vi"), "queryRef": "ForecastMetrics.model_label_vi", "active": True, "displayName": "Mô hình"},
                        {"field": _col_field("ForecastMetrics", "eval_period_vi"), "queryRef": "ForecastMetrics.eval_period_vi", "active": True, "displayName": "Giai đoạn"},
                        {"field": _col_field("ForecastMetrics", "n_months"), "queryRef": "ForecastMetrics.n_months", "active": True, "displayName": "Số tháng"},
                        {"field": _meas_field("KeyMeasures", "V2 DB MAE TB (USD/t)"), "queryRef": "KeyMeasures.V2 DB MAE TB (USD/t)", "active": True, "displayName": "MAE"},
                        {"field": _meas_field("KeyMeasures", "V2 DB RMSE TB (USD/t)"), "queryRef": "KeyMeasures.V2 DB RMSE TB (USD/t)", "active": True, "displayName": "RMSE"},
                        {"field": _meas_field("KeyMeasures", "V2 DB MAPE TB (%)"), "queryRef": "KeyMeasures.V2 DB MAPE TB (%)", "active": True, "displayName": "MAPE (%)"},
                    ]}
                },
            ),
            # Multi-horizon & 2026 View (initially hidden)
            _make_chart(
                "c_fc_2026", "lineChart", CX, ROW1_Y, CW, ROW1_H,
                "Dự báo giá gạo VN 5% giai đoạn 01–06/2026 (95% CI)", "Origin: 12/2025 · Đường dự báo điểm kèm cận dưới & cận trên 95%",
                {
                    "Category": {"projections": [{"field": _col_field("ForecastFuture2026", "month_date"), "queryRef": "ForecastFuture2026.month_date", "active": True}]},
                    "Y": {"projections": [
                        {"field": _meas_field("KeyMeasures", "V2 DB 2026 Dự báo (USD/t)"), "queryRef": "KeyMeasures.V2 DB 2026 Dự báo (USD/t)", "displayName": "Dự báo điểm"},
                        {"field": _meas_field("KeyMeasures", "V2 DB 2026 Cận dưới 95%"), "queryRef": "KeyMeasures.V2 DB 2026 Cận dưới 95%", "displayName": "Cận dưới 95%"},
                        {"field": _meas_field("KeyMeasures", "V2 DB 2026 Cận trên 95%"), "queryRef": "KeyMeasures.V2 DB 2026 Cận trên 95%", "displayName": "Cận trên 95%"},
                    ]},
                },
                hidden=True,
            ),
            _make_chart(
                "c_fc_hmap", "lineChart", CX, ROW2_Y, 534, ROW2_H,
                "Sai số MAPE (%) theo chân trời h=1..6 tháng", "Kiểm định ngược toàn giai đoạn 2023–2025",
                {
                    "Category": {"projections": [{"field": _col_field("ForecastMultiHorizonMetrics", "horizon"), "queryRef": "ForecastMultiHorizonMetrics.horizon", "active": True}]},
                    "Y": {"projections": [
                        {"field": _meas_field("KeyMeasures", "V2 DB MH MAPE SARIMAX"), "queryRef": "KeyMeasures.V2 DB MH MAPE SARIMAX", "displayName": "SARIMAX"},
                        {"field": _meas_field("KeyMeasures", "V2 DB MH MAPE XGB Đối thủ"), "queryRef": "KeyMeasures.V2 DB MH MAPE XGB Đối thủ", "displayName": "XGB Đối thủ"},
                        {"field": _meas_field("KeyMeasures", "V2 DB MH MAPE Naive"), "queryRef": "KeyMeasures.V2 DB MH MAPE Naive", "displayName": "Naive"},
                        {"field": _meas_field("KeyMeasures", "V2 DB MH MAPE SARIMA"), "queryRef": "KeyMeasures.V2 DB MH MAPE SARIMA", "displayName": "SARIMA"},
                        {"field": _meas_field("KeyMeasures", "V2 DB MH MAPE XGB Cơ bản"), "queryRef": "KeyMeasures.V2 DB MH MAPE XGB Cơ bản", "displayName": "XGB Cơ bản"},
                    ]},
                },
                filters=[_cat_in_filter("p06_mh_ep", "ForecastMultiHorizonMetrics", "eval_period", ["2023-2025"])],
                hidden=True,
            ),
            _make_chart(
                "c_fc_dvr", "tableEx", CX + 534 + GAP, ROW2_Y, 534, ROW2_H,
                "So sánh Direct vs Recursive (h=1..6)", "Giai đoạn 2023–2025 · Đơn vị MAE: USD/tấn",
                {
                    "Values": {"projections": [
                        {"field": _col_field("ForecastDirectVsRecursive", "horizon"), "queryRef": "ForecastDirectVsRecursive.horizon", "active": True, "displayName": "h"},
                        {"field": _col_field("ForecastDirectVsRecursive", "model_label_vi"), "queryRef": "ForecastDirectVsRecursive.model_label_vi", "active": True, "displayName": "Mô hình"},
                        {"field": _meas_field("KeyMeasures", "V2 DB DVR Direct MAE"), "queryRef": "KeyMeasures.V2 DB DVR Direct MAE", "active": True, "displayName": "Direct MAE"},
                        {"field": _meas_field("KeyMeasures", "V2 DB DVR Recursive MAE"), "queryRef": "KeyMeasures.V2 DB DVR Recursive MAE", "active": True, "displayName": "Rec MAE"},
                        {"field": _col_field("ForecastDirectVsRecursive", "winner"), "queryRef": "ForecastDirectVsRecursive.winner", "active": True, "displayName": "Thắng"},
                    ]}
                },
                filters=[_cat_in_filter("p06_dvr_ep", "ForecastDirectVsRecursive", "eval_period", ["2023-2025"])],
                hidden=True,
            ),
        ]
    )
    for v in p06_visuals:
        if v["name"] in ("b_p06_s1_off", "b_p06_mh_on"):
            v["isHidden"] = True
    bookmarks.extend([
        _make_bookmark("bm_p06_step1", "P6: 1 bước (2023–2025)", "p06", p06_s1_ids, p06_mh_ids),
        _make_bookmark("bm_p06_mh2026", "P6: Đa bước & 2026", "p06", p06_mh_ids, p06_s1_ids),
    ])
    page_defs.append(("p06", p06_meta, p06_visuals))

    # ---- PAGE 7: Drill-through Chi tiết 63 tỉnh (HiddenInViewMode) ----
    p07_meta = {
        "$schema": SCHEMA_PAGE, "name": "p07", "displayName": "Chi tiết 63 tỉnh",
        "displayOption": "FitToPage", "width": 1280, "height": 720,
        "type": "Drillthrough",
        "visibility": "HiddenInViewMode",
        "pageBinding": {
            "name": "dt_year_63_provinces",
            "type": "Drillthrough",
            "referenceScope": "Default",
            "acceptsFilterContext": "Default",
            "parameters": [{
                "name": "param_year",
                "boundFilter": "p07_dt_year",
                "fieldExpr": {"Column": {"Expression": {"SourceRef": {"Entity": "CalendarYear"}}, "Property": "Year"}},
            }],
        },
        "filterConfig": {"filters": [
            {
                "name": "p07_dt_year",
                "field": _col_field("CalendarYear", "Year"),
                "type": "Categorical",
            },
            _cat_in_filter("p07_prov_only", "NSOProvincial", "geo_level", ["province"]),
        ]},
    }
    p07_visuals = (
        _make_sidebar("Chi tiết 63 tỉnh", "Drill-through theo năm từ Trang 1 · Nguồn: NSO V06.13–V06.24")
        + [
            _make_button("b_p07_back", 896, 18, 120, 38, "← Quay lại", "Back", active=True),
            _make_slicer("s_p07_season", 1028, 14, 236, 48, "NSOProvincial", "season_label_vi", "Vụ lúa"),
        ]
        + _kpi_row([
            ("Tỉnh sản lượng số 1", "V2 Tỉnh Dẫn đầu SL", "V2 Tỉnh Ref Dẫn đầu SL", TEAL, "14D"),
            ("Tỉnh năng suất số 1", "V2 Tỉnh Dẫn đầu NS", "V2 Tỉnh Ref Dẫn đầu NS", GOLD, "14D"),
            ("Tổng SL các tỉnh", "V2 Tỉnh Sản lượng năm mới nhất", "V2 Tỉnh Ref Năm", BLUE),
            ("Tổng DT các tỉnh", "V2 Tỉnh Diện tích năm mới nhất", "V2 Tỉnh Ref Năm", TEAL_DARK),
        ], prefix="p07_k")
        + [
            _make_chart(
                "c_p07_top15", "clusteredBarChart", CX, CTRL_Y, 534, 536,
                "Top 15 tỉnh theo sản lượng", "Tự động lọc theo năm bạn chọn khi Drill-through",
                {
                    "Category": {"projections": [{"field": _col_field("NSOProvincial", "province_name_vi"), "queryRef": "NSOProvincial.province_name_vi", "active": True}]},
                    "Y": {"projections": [{"field": _meas_field("KeyMeasures", "V2 Tỉnh Sản lượng năm mới nhất"), "queryRef": "KeyMeasures.V2 Tỉnh Sản lượng năm mới nhất"}]},
                },
                sort_def={"sort": [{"field": _meas_field("KeyMeasures", "V2 Tỉnh Sản lượng năm mới nhất"), "direction": "Descending"}]},
                filters=[_topn_filter("p07_t15", "NSOProvincial", "province_name_vi", "V2 Tỉnh Sản lượng năm mới nhất", 15)],
                objects={"dataPoint": [{"properties": {"fill": _color(TEAL)}}], "legend": [{"properties": {"show": _lit("false")}}]},
            ),
            _make_chart(
                "c_p07_tbl63", "tableEx", CX + 534 + GAP, CTRL_Y, 534, 536,
                "Bảng đầy đủ 63 tỉnh/TP", "Diện tích (ha), Sản lượng (tấn), Năng suất (kg/ha) & Tỷ trọng (%)",
                {
                    "Values": {"projections": [
                        {"field": _col_field("NSOProvincial", "province_name_vi"), "queryRef": "NSOProvincial.province_name_vi", "active": True, "displayName": "Tỉnh/TP"},
                        {"field": _meas_field("KeyMeasures", "V2 Tỉnh Diện tích năm mới nhất"), "queryRef": "KeyMeasures.V2 Tỉnh Diện tích năm mới nhất", "active": True, "displayName": "Diện tích (ha)"},
                        {"field": _meas_field("KeyMeasures", "V2 Tỉnh Sản lượng năm mới nhất"), "queryRef": "KeyMeasures.V2 Tỉnh Sản lượng năm mới nhất", "active": True, "displayName": "Sản lượng (tấn)"},
                        {"field": _meas_field("KeyMeasures", "V2 Tỉnh Năng suất năm mới nhất"), "queryRef": "KeyMeasures.V2 Tỉnh Năng suất năm mới nhất", "active": True, "displayName": "Năng suất (kg/ha)"},
                        {"field": _meas_field("KeyMeasures", "V2 Tỉnh Tỷ trọng SL (%)"), "queryRef": "KeyMeasures.V2 Tỉnh Tỷ trọng SL (%)", "active": True, "displayName": "Tỷ trọng (%)"},
                    ]}
                },
                sort_def={"sort": [{"field": _meas_field("KeyMeasures", "V2 Tỉnh Sản lượng năm mới nhất"), "direction": "Descending"}]},
            ),
        ]
    )
    page_defs.append(("p07", p07_meta, p07_visuals))

    # Write pages.json, page.json, visuals/*/visual.json
    _write_json(pages_dir / "pages.json", {
        "$schema": SCHEMA_PAGES_META,
        "pageOrder": [pid for pid, _, _ in page_defs],
        "activePageName": "p01",
    })
    for pid, meta, visuals in page_defs:
        pdir = pages_dir / pid
        _write_json(pdir / "page.json", meta)
        for v in visuals:
            _write_json(pdir / "visuals" / v["name"] / "visual.json", v)

    # Write bookmarks.json & individual .bookmark.json files
    _write_json(bookmarks_dir / "bookmarks.json", {
        "$schema": SCHEMA_BOOKMARKS_META,
        "items": [{"name": bm["name"]} for bm in bookmarks],
    })
    for bm in bookmarks:
        _write_json(bookmarks_dir / f"{bm['name']}.bookmark.json", bm)


def main() -> None:
    # 1. Theme
    theme = build_theme()
    _write_json(POWERBI_DIR / "theme.json", theme)
    _write_json(POWERBI_DIR / "R_v2" / "StaticResources" / "RegisteredResources" / "TLCN.json", theme)

    # 2. Semantic model (M_v2)
    build_expressions_tmdl()
    for tname, (obj, cols) in TRINO_TABLES.items():
        _write_trino_table_tmdl(tname, obj, cols)
    _write_field_param_tmdl("ParamVNMetric", "Chỉ số VN", [
        ("Sản lượng (tấn)", "V2 VN Sản lượng (tấn)"),
        ("Diện tích (ha)", "V2 VN Diện tích (ha)"),
        ("Năng suất (kg/ha)", "V2 VN Năng suất (kg/ha)"),
    ])
    _write_field_param_tmdl("ParamFAOMetric", "Chỉ số FAO", [
        ("Năng suất (kg/ha)", "V2 FAO Năng suất gia quyền"),
        ("Sản lượng (tấn)", "V2 FAO Tổng sản lượng (tấn)"),
        ("Diện tích (ha)", "V2 FAO Tổng diện tích (ha)"),
    ])
    _write_field_param_tmdl("ParamTradeMetric", "Chỉ số TM", [
        ("Kim ngạch (USD)", "V2 TM Tổng kim ngạch XK (USD)"),
        ("Khối lượng (tấn)", "V2 TM Tổng khối lượng XK (tấn)"),
        ("Đơn giá (USD/tấn)", "V2 TM Đơn giá XK gia quyền (USD/t)"),
    ])
    upgrade_key_measures()
    build_model_and_relationships()

    # 3. Report pages & bookmarks (R_v2)
    build_pages_and_bookmarks()
    print("Built Power BI v2 (Trino bi_serving + 7 pages + 10 bookmarks + 3 Field Parameters + Emerald Gold theme).")


if __name__ == "__main__":
    main()
