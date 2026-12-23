"""Unit tests for Trino BI serving layer (`bi_serving.py`)."""
from __future__ import annotations

from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in (ROOT, ROOT / "src"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from analytics import bi_serving  # noqa: E402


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
