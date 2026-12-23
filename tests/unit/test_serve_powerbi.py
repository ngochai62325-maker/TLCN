"""Unit tests for scripts/serve_powerbi.py and Power BI M_v2 Web.Contents configuration."""
from __future__ import annotations

import json
from pathlib import Path
import sys
import threading
import unittest
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import serve_powerbi  # noqa: E402

TABLE_FILES = {
    "FAO.tmdl": "fao_production.csv",
    "NSOAnnual.tmdl": "nso_national_annual.csv",
    "NSOSeasonal.tmdl": "nso_national_seasonal.csv",
    "NSOYield.tmdl": "nso_reported_yield.csv",
    "PSD.tmdl": "usda_psd.csv",
    "SUA.tmdl": "sua_components.csv",
    "Trade.tmdl": "trade_exports.csv",
    "USDAPrice.tmdl": "usda_price_reference.csv",
    "VNQuote.tmdl": "vn_quote.csv",
    "WB.tmdl": "wb_benchmark.csv",
}


def _write_bundle(root: Path, name: str, timestamp: str, batch: str, status: str = "COMPLETE") -> Path:
    bundle = root / name
    bundle.mkdir(parents=True, exist_ok=True)
    outputs = {}
    for filename in serve_powerbi.ALLOWED_FILES:
        if filename == "export_manifest.json":
            continue
        content = f"col1\n{name}\n".encode("utf-8-sig")
        (bundle / filename).write_bytes(content)
        outputs[filename] = {"filename": filename, "rows": 1}
    manifest = {
        "status": status,
        "format_version": "powerbi-csv-2",
        "published_batch": batch,
        "export_timestamp": timestamp,
        "outputs": outputs,
    }
    (bundle / "export_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return bundle


class ServePowerBITests(unittest.TestCase):
    def test_resolve_latest_bundle_picks_newest_complete(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_bundle(root, "b_old", "2026-11-10T00:00:00+00:00", "a" * 64)
            _write_bundle(root, "b_new", "2026-11-26T04:09:11+00:00", "b" * 64)
            _write_bundle(root, "b_incomplete", "2026-12-01T00:00:00+00:00", "c" * 64, status="STAGING")
            _write_bundle(root, ".powerbi-staging", "2026-12-02T00:00:00+00:00", "d" * 64)

            bundle_dir, manifest = serve_powerbi.resolve_latest_bundle(root)
            self.assertEqual(bundle_dir.name, "b_new")
            self.assertEqual(manifest["published_batch"], "b" * 64)

    def test_resolve_latest_bundle_raises_when_empty(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(FileNotFoundError):
                serve_powerbi.resolve_latest_bundle(Path(tmp))

    def test_http_server_serves_files_rejects_bad_paths_and_picks_up_new_bundle(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            first = _write_bundle(root, "bundle_1", "2026-11-10T00:00:00+00:00", "1" * 64)
            server = serve_powerbi.create_server(root, host="127.0.0.1", port=0)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{server.server_address[1]}"

                with urllib.request.urlopen(f"{base}/health") as resp:
                    self.assertEqual(resp.status, 200)
                    health = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(health["bundle"], "bundle_1")
                    self.assertEqual(health["published_batch"], "1" * 64)

                with urllib.request.urlopen(f"{base}/export_manifest.json") as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertIn("application/json", resp.headers.get("Content-Type", ""))
                    self.assertEqual(resp.read(), (first / "export_manifest.json").read_bytes())

                with urllib.request.urlopen(f"{base}/nso_reported_yield.csv") as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertIn("text/csv", resp.headers.get("Content-Type", ""))
                    self.assertEqual(resp.read(), (first / "nso_reported_yield.csv").read_bytes())

                for bad_path in ("/../secret.txt", "/unknown.csv", "/subdir/export_manifest.json"):
                    with self.assertRaises(urllib.error.HTTPError) as ctx:
                        urllib.request.urlopen(f"{base}{bad_path}")
                    self.assertEqual(ctx.exception.code, 404)

                second = _write_bundle(root, "bundle_2", "2026-11-26T04:09:11+00:00", "2" * 64)
                with urllib.request.urlopen(f"{base}/health") as resp:
                    health2 = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(health2["bundle"], "bundle_2")

                with urllib.request.urlopen(f"{base}/export_manifest.json") as resp:
                    self.assertEqual(resp.read(), (second / "export_manifest.json").read_bytes())
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)

    def test_m_v2_tmdl_uses_trino_rest_api(self):
        m_v2 = ROOT / "powerbi" / "M_v2" / "definition"
        expr_text = (m_v2 / "expressions.tmdl").read_text(encoding="utf-8")
        self.assertIn('expression TrinoBaseUrl = "http://127.0.0.1:18080"', expr_text)
        self.assertIn("expression fnQueryTrino =", expr_text)
        self.assertNotIn("ExportBaseUrl", expr_text)
        self.assertNotIn("ExportFolder", expr_text)
        self.assertNotIn("C:\\", expr_text)

        model_text = (m_v2 / "model.tmdl").read_text(encoding="utf-8")
        self.assertIn('"TrinoBaseUrl"', model_text)
        self.assertIn('"fnQueryTrino"', model_text)
        self.assertNotIn('"ExportFolder"', model_text)

        for tmdl_name in TABLE_FILES:
            text = (m_v2 / "tables" / tmdl_name).read_text(encoding="utf-8")
            self.assertIn("fnQueryTrino(", text)
            self.assertIn("iceberg.bi_serving.", text)
            self.assertNotIn("File.Contents", text)
            self.assertNotIn("ExportFolder", text)
            self.assertNotIn("C:\\", text)

        for tmdl_name in ("ForecastPredictions.tmdl", "ForecastMetrics.tmdl"):
            text = (m_v2 / "tables" / tmdl_name).read_text(encoding="utf-8")
            self.assertIn("fnQueryTrino(", text)
            self.assertIn("iceberg.bi_serving.", text)
            self.assertNotIn("File.Contents", text)
            self.assertNotIn("C:\\", text)

        r_v2 = ROOT / "powerbi" / "R_v2" / "definition" / "pages"
        pages_meta = json.loads((r_v2 / "pages.json").read_text(encoding="utf-8"))
        self.assertIn("p06", pages_meta["pageOrder"])
        self.assertIn("p07", pages_meta["pageOrder"])
        for page_id in ("p06", "p07"):
            p_dir = r_v2 / page_id
            self.assertTrue((p_dir / "page.json").is_file())
            for json_file in p_dir.rglob("*.json"):
                json.loads(json_file.read_text(encoding="utf-8"))

    def test_r_v2_bookmarks_and_topn_filters_valid(self):
        r_def = ROOT / "powerbi" / "R_v2" / "definition"
        bm_files = sorted((r_def / "bookmarks").glob("*.bookmark.json"))
        self.assertEqual(len(bm_files), 10)
        for bm_file in bm_files:
            bm = json.loads(bm_file.read_text(encoding="utf-8"))
            self.assertEqual(bm["explorationState"]["version"], "1.0")
            for section in bm["explorationState"]["sections"].values():
                for v_name, vc in section["visualContainers"].items():
                    sv = vc.get("singleVisual", {})
                    if "display" in sv:
                        self.assertEqual(
                            sv["display"].get("mode"),
                            "hidden",
                            f"{bm_file.name}: {v_name} has invalid display.mode",
                        )

        topn_count = 0
        for v_file in sorted((r_def / "pages").rglob("visual.json")):
            vis = json.loads(v_file.read_text(encoding="utf-8"))
            for flt in vis.get("filterConfig", {}).get("filters", []):
                where = flt.get("filter", {}).get("Where", [])
                for clause in where:
                    cond = clause.get("Condition", {})
                    self.assertNotIn("TopN", cond, f"{v_file}: legacy Condition.TopN is invalid")
                if flt.get("type") == "TopN":
                    topn_count += 1
                    from_items = flt["filter"]["From"]
                    sub_items = [
                        it for it in from_items
                        if it.get("Type") == 2 and "Subquery" in it.get("Expression", {})
                    ]
                    self.assertEqual(len(sub_items), 1, f"{v_file}: missing TopN Subquery in From")
                    query = sub_items[0]["Expression"]["Subquery"]["Query"]
                    self.assertGreater(query.get("Top", 0), 0)
                    self.assertTrue(query.get("OrderBy"))
                    self.assertTrue(query.get("Select"))
                    in_cond = where[0]["Condition"]["In"]
                    self.assertEqual(in_cond["Table"]["SourceRef"]["Source"], "subquery")
        self.assertEqual(topn_count, 3)

        fp_visuals = set()
        for v_file in sorted((r_def / "pages").rglob("visual.json")):
            vis = json.loads(v_file.read_text(encoding="utf-8"))
            v_type = vis["visual"]["visualType"]
            qs = vis["visual"].get("query", {}).get("queryState", {})
            for role_name, role in qs.items():
                for proj in role.get("projections", []):
                    ent = (
                        proj.get("field", {})
                        .get("Column", {})
                        .get("Expression", {})
                        .get("SourceRef", {})
                        .get("Entity", "")
                    )
                    if v_type != "slicer":
                        self.assertFalse(
                            ent.startswith("Param") and ent.endswith("Metric"),
                            f"{v_file}: non-slicer visual projects {ent} directly in {role_name}.projections",
                        )
                fps = role.get("fieldParameters", [])
                if fps:
                    self.assertEqual(role_name, "Y")
                    self.assertEqual(len(fps), 1)
                    fp = fps[0]
                    self.assertEqual(fp.get("index"), 0)
                    self.assertEqual(fp.get("length"), 1)
                    p_ent = fp["parameterExpr"]["Column"]["Expression"]["SourceRef"]["Entity"]
                    self.assertTrue(p_ent.startswith("Param") and p_ent.endswith("Metric"))
                    self.assertTrue(role["projections"])
                    first_meas = role["projections"][0]["field"]["Measure"]
                    self.assertEqual(first_meas["Expression"]["SourceRef"]["Entity"], "KeyMeasures")
                    fp_visuals.add(vis["name"])
        self.assertEqual(fp_visuals, {"c_vn_main", "c_fao_rank", "c_fao_trend", "c_tm_year"})

    def test_http_server_serves_forecast_files_and_rejects_bad_paths(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            powerbi_root = root / "powerbi"
            forecast_root = root / "forecast"
            forecast_root.mkdir(parents=True)
            _write_bundle(powerbi_root, "bundle_1", "2026-11-10T00:00:00+00:00", "1" * 64)
            (forecast_root / "forecast_predictions.csv").write_text("month_key,model_name\n202301,naive\n", encoding="utf-8")
            (forecast_root / "forecast_metrics.csv").write_text("model_name,mape\nnaive,3.0\n", encoding="utf-8")
            (forecast_root / "dq19_cross_audit_report.json").write_text('{"status":"PASS"}', encoding="utf-8")

            server = serve_powerbi.create_server(powerbi_root, host="127.0.0.1", port=0, forecast_root=forecast_root)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{server.server_address[1]}"
                with urllib.request.urlopen(f"{base}/health") as resp:
                    health = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(
                        health["forecast_files"],
                        ["dq19_cross_audit_report.json", "forecast_metrics.csv", "forecast_predictions.csv"],
                    )

                with urllib.request.urlopen(f"{base}/forecast/forecast_predictions.csv") as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertIn("text/csv", resp.headers.get("Content-Type", ""))
                    self.assertIn("202301,naive", resp.read().decode("utf-8"))

                with urllib.request.urlopen(f"{base}/forecast/dq19_cross_audit_report.json") as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertIn("application/json", resp.headers.get("Content-Type", ""))
                    self.assertEqual(json.loads(resp.read().decode("utf-8")), {"status": "PASS"})

                for bad_path in ("/forecast/../secret.txt", "/forecast/unknown.csv", "/forecast/"):
                    with self.assertRaises(urllib.error.HTTPError) as ctx:
                        urllib.request.urlopen(f"{base}{bad_path}")
                    self.assertEqual(ctx.exception.code, 404)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
