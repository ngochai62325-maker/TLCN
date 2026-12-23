"""Unit tests for Trino BI serving layer (`bi_serving.py`) and upgraded Power BI v2 (`M_v2`/`R_v2`)."""
from __future__ import annotations

import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in (ROOT, ROOT / "src"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from analytics import bi_serving  # noqa: E402

M_DEF = ROOT / "powerbi" / "M_v2" / "definition"
R_DEF = ROOT / "powerbi" / "R_v2" / "definition"

TRINO_TABLES = (
    "NSOAnnual", "NSOSeasonal", "NSOYield", "NSOProvincial",
    "FAO", "SUA", "PSD", "WB", "USDAPrice", "VNQuote", "Trade",
    "ForecastPredictions", "ForecastMetrics",
    "ForecastMultiHorizon", "ForecastMultiHorizonMetrics",
    "ForecastFuture2026", "ForecastDirectVsRecursive",
)
FIELD_PARAMS = ("ParamVNMetric", "ParamFAOMetric", "ParamTradeMetric")


def test_view_definitions_are_read_only_and_complete():
    defs = bi_serving.view_definitions()
    assert tuple(defs.keys()) == bi_serving.VIEW_NAMES
    assert len(defs) == 11

    for name, sql in defs.items():
        assert sql.startswith(f"CREATE TABLE iceberg.bi_serving.{name} WITH (format = 'PARQUET') AS"), name
        assert "iceberg.gold_local." in sql, name
        # Never mutate gold_local
        body = sql.split(" AS", 1)[1]
        for forbidden in ("INSERT ", "UPDATE ", "DELETE ", "DROP ", "ALTER ", "MERGE ", "TRUNCATE "):
            assert forbidden not in body.upper(), f"{name} contains forbidden {forbidden}"

    # Critical NSO provincial pitfall check: GROUP BY source_geography_key, not geography_key
    nso_prov_sql = defs["v_nso_provincial"]
    assert "f.source_geography_key" in nso_prov_sql
    assert "ARRAY(MAP(VARCHAR, VARCHAR))" in nso_prov_sql
    assert "x['role'] = 'candidate'" in nso_prov_sql
    for tbl in ("V06.13.csv", "V06.15.csv", "V06.16.csv", "V06.24.csv"):
        assert tbl in nso_prov_sql

    # Global FAO + bilateral Trade (export + import) + WB input costs
    assert "is_core_asia_5" in defs["v_fao_production"]
    assert "is_country_scope" in defs["v_fao_production"]
    assert "'export' AS direction" in defs["v_trade_vn_bilateral"]
    assert "'import' AS direction" in defs["v_trade_vn_bilateral"]
    assert "is_core_7_partners" in defs["v_trade_vn_bilateral"]
    assert "urea_ee_bulk" in defs["v_wb_benchmark"]
    assert "series_group" in defs["v_wb_benchmark"]


def test_sync_forecast_tables_builds_six_iceberg_tables(monkeypatch, tmp_path):
    (tmp_path / "forecast_predictions.csv").write_text(
        "month_key,model_name,split,actual_usd_t,predicted_usd_t,error_usd_t,abs_pct_error\n"
        "202301,sarimax_exog,test,440.66,435.0,5.66,1.28\n",
        encoding="utf-8",
    )
    (tmp_path / "forecast_metrics.csv").write_text(
        "model_name,eval_period,n_months,mae,rmse,mape\n"
        "sarimax_exog,2023-2025,36,11.2085,14.9603,2.2391\n",
        encoding="utf-8",
    )
    mh = tmp_path / "multi_horizon"
    mh.mkdir()
    (mh / "multi_horizon_predictions.csv").write_text(
        "horizon,origin_month_key,month_key,model_name,split,actual_usd_t,predicted_usd_t,lower_95,upper_95,error_usd_t,abs_pct_error\n"
        "1,202212,202301,naive,test,440.66,432.35,,,8.31,1.88\n",
        encoding="utf-8",
    )
    (mh / "multi_horizon_recursive_predictions.csv").write_text(
        "horizon,origin_month_key,month_key,model_name,split,actual_usd_t,predicted_usd_t,lower_95,upper_95,error_usd_t,abs_pct_error\n"
        "1,202212,202301,naive,test,440.66,432.35,,,8.31,1.88\n",
        encoding="utf-8",
    )
    (mh / "multi_horizon_metrics.csv").write_text(
        "horizon,model_name,eval_period,n_months,mae,rmse,mape,smape,mase_vs_naive_h\n"
        "1,sarimax_exog,2023-2025,36,11.2,14.9,2.24,2.23,0.76\n",
        encoding="utf-8",
    )
    (mh / "multi_horizon_recursive_metrics.csv").write_text(
        "horizon,model_name,eval_period,n_months,mae,rmse,mape,smape,mase_vs_naive_h\n"
        "1,sarimax_exog,2023-2025,36,11.2,14.9,2.24,2.23,0.76\n",
        encoding="utf-8",
    )
    (mh / "future_forecast_2026_h1_h6.csv").write_text(
        "horizon,origin_month_key,month_key,month_start,model_name,predicted_usd_t,lower_95,upper_95,pi_method\n"
        "1,202512,202601,2026-01-01,sarimax_exog,355.7,331.9,381.2,analytical_95\n",
        encoding="utf-8",
    )
    (mh / "future_forecast_2026_recursive_h1_h6.csv").write_text(
        "horizon,origin_month_key,month_key,month_start,model_name,predicted_usd_t,lower_95,upper_95,pi_method\n"
        "1,202512,202601,2026-01-01,sarimax_exog,355.7,331.9,381.2,analytical_95\n",
        encoding="utf-8",
    )
    (mh / "direct_vs_recursive_comparison.csv").write_text(
        "horizon,model_name,eval_period,n_months,direct_mae,recursive_mae,delta_mae_rec_minus_dir,pct_diff_mae,direct_rmse,recursive_rmse,direct_mape,recursive_mape,direct_mase,recursive_mase,winner\n"
        "2,xgb_base,2023,12,46.48,52.48,6.0,12.9,55.09,59.64,8.45,9.67,1.36,1.54,direct\n",
        encoding="utf-8",
    )

    executed: list[str] = []
    monkeypatch.setattr(bi_serving, "trino_execute", lambda sql, **kw: executed.append(sql) or {"rows": []})

    counts = bi_serving.sync_forecast_tables(forecast_dir=tmp_path, trino_url="http://127.0.0.1:18080")
    assert tuple(counts.keys()) == bi_serving.FORECAST_TABLE_NAMES
    assert counts["forecast_predictions_1step"] == 1
    assert counts["forecast_multi_horizon_predictions"] == 2
    assert counts["forecast_future_2026"] == 2
    assert executed[0] == "CREATE SCHEMA IF NOT EXISTS iceberg.bi_serving"
    assert any("WITH (format = 'PARQUET')" in s for s in executed)
    assert any("INSERT INTO iceberg.bi_serving.forecast_future_2026" in s and "DATE '2026-01-01'" in s for s in executed)
    assert any("NULL" in s for s in executed if "forecast_multi_horizon_predictions" in s and "INSERT INTO" in s)


def test_sync_all_with_real_exports_forecast_specs():
    specs = bi_serving.build_forecast_table_specs(ROOT / "exports" / "forecast")
    counts = {name: len(rows) for name, _, rows in specs}
    assert counts["forecast_predictions_1step"] == 180
    assert counts["forecast_metrics_1step"] == 15
    assert counts["forecast_multi_horizon_predictions"] == 2160
    assert counts["forecast_multi_horizon_metrics"] == 180
    assert counts["forecast_future_2026"] == 60
    assert counts["forecast_direct_vs_recursive"] == 90


def test_m_v2_trino_model_and_field_parameters():
    expr_text = (M_DEF / "expressions.tmdl").read_text(encoding="utf-8")
    assert 'expression TrinoBaseUrl = "http://127.0.0.1:18080"' in expr_text
    assert "expression fnQueryTrino =" in expr_text
    assert "Uri.Parts" in expr_text
    assert "ExportBaseUrl" not in expr_text
    assert "File.Contents" not in expr_text

    model_text = (M_DEF / "model.tmdl").read_text(encoding="utf-8")
    for tname in (*TRINO_TABLES, *FIELD_PARAMS):
        assert f"ref table {tname}" in model_text, f"Missing ref table {tname}"
    assert '"TrinoBaseUrl"' in model_text
    assert '"fnQueryTrino"' in model_text

    for tname in TRINO_TABLES:
        text = (M_DEF / "tables" / f"{tname}.tmdl").read_text(encoding="utf-8")
        assert 'fnQueryTrino("SELECT ' in text, tname
        assert "FROM iceberg.bi_serving." in text, tname
        assert "ExportBaseUrl" not in text, tname
        assert "File.Contents" not in text, tname

    for fp in FIELD_PARAMS:
        text = (M_DEF / "tables" / f"{fp}.tmdl").read_text(encoding="utf-8")
        assert "extendedProperty ParameterMetadata =" in text, fp
        assert '"version": 3' in text and '"kind": 2' in text, fp
        assert "NAMEOF('KeyMeasures'[" in text, fp
        assert "groupByColumn:" in text, fp

    rels = (M_DEF / "relationships.tmdl").read_text(encoding="utf-8")
    assert "fromColumn: NSOProvincial.year" in rels
    assert "toColumn: CalendarYear.Year" in rels


def test_r_v2_pages_bounds_measures_bookmarks_and_drillthrough():
    # Collect all defined measures in KeyMeasures.tmdl
    km_text = (M_DEF / "tables" / "KeyMeasures.tmdl").read_text(encoding="utf-8")
    defined_measures = set(re.findall(r"^\tmeasure '([^']+)'\s*=", km_text, re.M))

    pages_meta = json.loads((R_DEF / "pages" / "pages.json").read_text(encoding="utf-8"))
    assert pages_meta["pageOrder"] == ["p01", "p02", "p03", "p04", "p05", "p06", "p07"]

    # Check Drill-through page p07
    p07 = json.loads((R_DEF / "pages" / "p07" / "page.json").read_text(encoding="utf-8"))
    assert p07["type"] == "Drillthrough"
    assert p07["visibility"] == "HiddenInViewMode"
    assert p07["pageBinding"]["type"] == "Drillthrough"
    assert p07["pageBinding"]["parameters"][0]["fieldExpr"]["Column"]["Property"] == "Year"

    all_visuals_by_page: dict[str, set[str]] = {}
    for pid in pages_meta["pageOrder"]:
        pdir = R_DEF / "pages" / pid
        json.loads((pdir / "page.json").read_text(encoding="utf-8"))
        vmap: dict[str, dict] = {}
        for vfile in (pdir / "visuals").rglob("visual.json"):
            vj = json.loads(vfile.read_text(encoding="utf-8"))
            vmap[vj["name"]] = vj
            pos = vj["position"]
            assert pos["x"] >= 0 and pos["y"] >= 0, f"{pid}/{vj['name']} negative pos"
            assert pos["x"] + pos["width"] <= 1280, f"{pid}/{vj['name']} overflows right"
            assert pos["y"] + pos["height"] <= 720, f"{pid}/{vj['name']} overflows bottom"

            # Verify every referenced measure exists in KeyMeasures.tmdl
            vtext = json.dumps(vj, ensure_ascii=False)
            for mref in re.findall(r'"Entity": "KeyMeasures"\},\s*"Property": "([^"]+)"', vtext):
                assert mref in defined_measures, f"{pid}/{vj['name']} references missing measure: {mref}"

        all_visuals_by_page[pid] = set(vmap.keys())

        # Check zero overlap among visible content visuals (excluding sidebar background shape & pg_header)
        content_visible = [
            v for v in vmap.values()
            if not v.get("isHidden", False)
            and v["name"] not in ("sb_bg", "sb_brand", "sb_nav", "sb_status")
        ]
        for i in range(len(content_visible)):
            a = content_visible[i]["position"]
            for j in range(i + 1, len(content_visible)):
                b = content_visible[j]["position"]
                overlap_x = min(a["x"] + a["width"], b["x"] + b["width"]) - max(a["x"], b["x"])
                overlap_y = min(a["y"] + a["height"], b["y"] + b["height"]) - max(a["y"], b["y"])
                assert not (overlap_x > 0 and overlap_y > 0), (
                    f"{pid}: visible overlap between {content_visible[i]['name']} and {content_visible[j]['name']}"
                )

    # Check bookmarks metadata & target visual integrity
    bm_dir = R_DEF / "bookmarks"
    bm_meta = json.loads((bm_dir / "bookmarks.json").read_text(encoding="utf-8"))
    assert len(bm_meta["items"]) == 10
    for item in bm_meta["items"]:
        bm_id = item["name"]
        bm = json.loads((bm_dir / f"{bm_id}.bookmark.json").read_text(encoding="utf-8"))
        assert bm["options"]["suppressData"] is True, bm_id
        active_sec = bm["explorationState"]["activeSection"]
        assert active_sec in all_visuals_by_page, bm_id
        for target_v in bm["options"]["targetVisualNames"]:
            assert target_v in all_visuals_by_page[active_sec], f"{bm_id} targets missing {target_v}"
