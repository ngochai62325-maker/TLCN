from contextlib import contextmanager, nullcontext
from decimal import Decimal
import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from analytics import VERSION
from analytics.marts.powerbi import SCHEMAS as MART_SCHEMAS
from analytics.powerbi import ExportSession, SCHEMAS, csv_read, export_bundle, publication_fence, verify_bundle
from analytics.queries import PERIODS, compile_query
from gold.keys import fingerprint, key
from gold.rules import SUA
from gold.spec import load_spec

BATCH = "a" * 64
MANIFEST = "b" * 64
GEO12 = "c" * 64
GEO14 = "d" * 64


def source_rows(table):
    rows = []

    def add(year, measure, season, value, unit):
        rows.append(
            dict(
                year_key=year,
                measure=measure,
                season=season,
                value=value,
                unit=unit,
                source_table=table,
                source_level="national",
                geography_key=GEO12 if table == "V06.12.csv" else GEO14,
                source_geography_key="__national_table_scope",
                statistic_kind="quantity",
                release_status="provisional",
                quality_status="warn",
            )
        )

    if table == "V06.12.csv":
        for year, p, a in [(2020, "123456789.12345678", "5"), (2021, None, "6"), (2022, "0", None)]:
            add(year, "production", "annual", p, "tonne")
            if year != 2022:
                add(year, "area", "annual", a, "hectare")
            add(year, "production", "winter_spring", p, "tonne")
            add(year, "area", "winter_spring", a, "hectare")
    else:
        for year, y in [(2020, "3690"), (2021, None), (2022, "6100")]:
            add(year, "yield", "annual", y, "kg/hectare")
    return pd.DataFrame(rows)


class Client:
    def __init__(self, mutate=None):
        self.batch = None
        self.evidence = []
        self.mutate = mutate
        self.calls = []

    def query(self, name, **params):
        self.calls.append((name, params))
        self.batch = BATCH
        m = {"outputs": {n: {"uuid": "uuid-" + n, "snapshot_id": "123"} for n in load_spec()}}
        sql, definition = compile_query(name, params, m)
        self.evidence.append(
            dict(
                query=name,
                parameters=params,
                version=VERSION,
                cache="DISABLED",
                batch=BATCH,
                manifest_sha256=MANIFEST,
                definition_sha256=definition,
                compiled_sql_sha256=hashlib.sha256((sql or "").encode()).hexdigest(),
                publication_info=dict(status="PUBLISHED", dq="ACCEPT", model="test-model", source_count=9),
            )
        )
        if name == "publication":
            frame = pd.DataFrame([dict(table=n, uuid=v["uuid"], snapshot_id=v["snapshot_id"], rows=3) for n, v in m["outputs"].items()])
        elif name == "fact_overview":
            fact = params["fact"]
            a, b = (202001, 202003) if PERIODS[fact] == "month_key" else (20200101, 20200103) if PERIODS[fact] == "date_key" else (2020, 2022)
            frame = pd.DataFrame([dict(rows=3, numeric_observations=2, missing_observations=1, first_period=a, last_period=b, represented_periods=3)])
        elif name == "nso_scope_catalogue":
            table = params["source_table"]
            df = source_rows(table)
            frame = df.drop_duplicates(["measure", "season"]).drop(columns=["year_key", "value"]).assign(first_year=2020, last_year=2022)
        elif name == "nso_observations":
            frame = source_rows(params["source_table"])
        else:
            raise AssertionError(name)
        return self.mutate(self, name, params, frame) if self.mutate else frame


def _mart_query(name, **p):
    def geo(code):
        return key("dim_source_geography", ["faostat_m49", "faostat", code])

    product = lambda code: key("dim_source_product", ["faostat_cpc", code])
    if name == "catalogue":
        if p["kind"] == "geographies":
            rows = [dict(geography_key=geo(c), identity_namespace="faostat_m49", identity_scope="faostat", source_identity=c, source_labels_json=json.dumps([{"label": "Area " + c}])) for c in ("356", "360", "704", "764", "586", "156", "458", "608")]
            rows.append(dict(geography_key="usda", identity_namespace="usda_psd_country", identity_scope="usda_psd", source_identity="Vietnam", source_labels_json="[]"))
        elif p["kind"] == "products":
            rows = [dict(product_key=product(c), identity_namespace="faostat_cpc", source_identity=c) for c in ("0113", "23161.02")] + [dict(product_key="rice", identity_namespace="usda_psd", source_identity="Rice, Milled")]
        else:
            rows = [
                dict(price_series_key="wb", series_identity_json='["rice_thai_5"]'),
                dict(price_series_key="vn", series_identity_json=json.dumps(["An Giang", "Lúa IR 50404 (lúa tươi)", "Thương lái thu mua", "VND/kg", "VND", "CTV địa phương"])),
                dict(price_series_key="yb_th", series_identity_json=json.dumps(["THAILAND", "5-PERCENT BROKEN", "FREIGHT ON BOARD PRICE"])),
                dict(price_series_key="yb_vn", series_identity_json=json.dumps(["VIETNAM", "5-PERCENT BROKEN", "FREIGHT ON BOARD PRICE"])),
                dict(price_series_key="yb_in", series_identity_json=json.dumps(["INDIA", "5-PERCENT PARBOILED", "FREIGHT ON BOARD PRICE"])),
                dict(price_series_key="yb_pk", series_identity_json=json.dumps(["PAKISTAN", "5-PERCENT BROKEN", "FREIGHT ON BOARD PRICE"])),
            ]
    elif name == "fao_production":
        rows = [dict(year_key=y, geography_key=g, product_key=product("0113"), product_identity="0113", production_t="12", area_ha="3", reported_yield_kg_ha=None, present_5312=1, present_5510=1, present_5412=1) for g in p["geographies"] for y in (1961, 1962)]
    elif name == "price_observations":
        if p.get("fact") == "fact_usda_price_reference":
            rows = [dict(period=y, reference_period="MARKETING", price_series_key=p["series"], value="500.0", missing_reason=None, dq_warnings_json="[]", unit="USD/tonne") for y in (2020, 2021)]
        elif p.get("series") == "wb" or p.get("fact") == "fact_price_monthly":
            rows = [dict(period=200001 + i if i < 12 else 200101, price_series_key=p["series"], value=str(10 + i), unit="USD/tonne") for i in range(13)]
        else:
            rows = [dict(period=d, price_series_key=p["series"], value="0" if i == 0 else None, unit="VND/kg") for i, d in enumerate((20210401, 20210403))]
    elif name == "sua":
        rows = [dict(year_key=2010, geography_key=geo("704"), product_key=product("23161.02"), **{k: v for c, m in SUA.items() for k, v in [(m, "-2" if c in ("5071", "5166") else None), ("present_" + c, 1)]})]
    elif name == "psd":
        rows = [dict(market_year=2024, crop_year="2024/2025", geography_key="usda", product_key="rice", metric="Ending Stocks", unit="tonne", value="23")]
    elif name == "trade":
        rows = [dict(year_key=p["start_year"], reporter_geography_key=geo("704"), partner_geography_key=geo(c), product_key=product("23161.02"), partner_identity=c, partner_labels=json.dumps([{"label": c}]), quantity_t="0" if c == "156" else "3", value_usd=None if c == "458" else "10", present_quantity=1, present_value=1) for c in ("156", "458", "608")]
    else:
        raise AssertionError(name)
    return pd.DataFrame(rows)


def test_complete_export_exact_cells_utf8_and_manifest(tmp_path):
    folder, m = export_bundle(tmp_path, Client(), fence=lambda p: nullcontext())
    assert folder.parent == tmp_path and verify_bundle(folder)["status"] == "COMPLETE"
    assert m["published_batch"] == BATCH and len(m["snapshots"]) == 17
    assert m["reconciliation"]["fact_observations"] == 27
    assert {n: v["rows"] for n, v in m["outputs"].items()} == {"fact_overview.csv": 9, "nso_national_annual.csv": 3, "nso_national_seasonal.csv": 3, "nso_reported_yield.csv": 3}
    annual = csv_read(folder / "nso_national_annual.csv", SCHEMAS["nso_national_annual.csv"])
    assert annual[0]["production_t"] == Decimal("123456789.12345678")
    assert annual[1]["production_t"] is None and annual[1]["production_present"] is True
    assert annual[2]["production_t"] == 0 and annual[2]["area_ha"] is None and annual[2]["area_present"] is False
    seasonal = (folder / "nso_national_seasonal.csv").read_text(encoding="utf-8-sig")
    assert "Đông xuân" in seasonal and "annual" not in seasonal and "123456789.12345678" in seasonal
    assert all((folder / n).read_bytes().startswith(b"\xef\xbb\xbf") for n in SCHEMAS)


def test_complete_11_csv_powerbi_bundle_and_tampering_rejected(tmp_path):
    class ReportClient(Client):
        def query(self, name, **params):
            if name in ("publication", "fact_overview", "nso_scope_catalogue", "nso_observations"):
                return super().query(name, **params)
            identities = {n: key("fixture_identity", [n]) for n in ("wb", "vn", "usda", "rice", "yb_th", "yb_vn", "yb_in", "yb_pk")}
            stub_params = {k: next((n for n, h in identities.items() if h == v), v) for k, v in params.items()}
            frame = _mart_query(name, **stub_params).replace(identities)
            bound = {"outputs": {n: {"uuid": "uuid-" + n, "snapshot_id": "123"} for n in load_spec()}}
            sql, digest = compile_query(name, params, bound)
            self.evidence.append(dict(query=name, parameters=params, version=VERSION, cache="DISABLED", batch=BATCH, manifest_sha256=MANIFEST, definition_sha256=digest, compiled_sql_sha256=hashlib.sha256(sql.encode()).hexdigest()))
            return frame

    folder, m = export_bundle(tmp_path, ReportClient(), fence=lambda p: nullcontext(), report=True)
    assert m["format_version"] == "powerbi-csv-2"
    assert set(m["outputs"]) == set(SCHEMAS) | set(MART_SCHEMAS)
    assert len(m["outputs"]) == 11
    assert verify_bundle(folder)["status"] == "COMPLETE"

    path = folder / "export_manifest.json"
    bad = json.loads(path.read_text(encoding="utf-8"))
    bad["sql_definitions"][-1]["compiled_sql_sha256"] = "0" * 64
    path.write_text(json.dumps(bad), encoding="utf-8")
    with pytest.raises(ValueError):
        verify_bundle(folder)


@pytest.mark.parametrize("mode", ["schema", "count", "batch", "manifest", "model", "unpublished", "snapshot", "version", "query_failure", "unit", "duplicate", "geography", "publication", "fractional_year"])
def test_rejected_inputs_leave_no_successful_manifest_or_partial_bundle(tmp_path, mode):
    def mutate(c, name, p, df):
        if name == "fact_overview":
            if mode == "schema":
                return df.rename(columns={"rows": "wrong"})
            if mode == "count":
                df.loc[0, "numeric_observations"] = 9
            if mode == "batch":
                c.batch = "e" * 64
                c.evidence[-1]["batch"] = c.batch
            if mode == "manifest":
                c.evidence[-1]["manifest_sha256"] = "e" * 64
            if mode == "version":
                c.evidence[-1]["version"] = "tampered"
            if mode == "query_failure":
                raise TimeoutError("Trino query timed out")
        if name == "publication":
            if mode == "unpublished":
                c.evidence[-1]["publication_info"]["status"] = "FAILED"
            if mode == "model":
                c.evidence[-1]["publication_info"]["model"] = None
            if mode == "snapshot":
                df.loc[0, "snapshot_id"] = "0"
        if name == "nso_observations":
            if mode == "unit":
                df.loc[0, "unit"] = "1000 tonnes"
            if mode == "duplicate":
                return pd.concat([df, df.iloc[:1]])
            if mode == "geography":
                df.loc[0, "geography_key"] = "e" * 64
            if mode == "publication":
                df.loc[0, "source_table"] = "V06.15.csv"
            if mode == "fractional_year":
                df["year_key"] = df.year_key.astype(float)
                df.loc[0, "year_key"] = 2020.5
        return df

    with pytest.raises(Exception):
        export_bundle(tmp_path, Client(mutate), fence=lambda p: nullcontext())
    assert list(tmp_path.iterdir()) == []


def test_exception_after_promotion_removes_candidate_but_preserves_old_export(tmp_path):
    previous, _ = export_bundle(tmp_path, Client(), fence=lambda p: nullcontext())
    original = (previous / "export_manifest.json").read_bytes()

    @contextmanager
    def lost_response(payload):
        yield
        raise RuntimeError("Guard response lost/publication changed")

    with pytest.raises(RuntimeError):
        export_bundle(tmp_path, Client(), fence=lost_response)
    assert list(tmp_path.iterdir()) == [previous] and (previous / "export_manifest.json").read_bytes() == original


def test_publication_fence_checks_before_and_after_promotion():
    m = {"outputs": {n: {"uuid": "uuid-" + n, "snapshot_id": "123"} for n in load_spec()}, "batch": BATCH}
    sql, h = compile_query("fact_overview", {"fact": "fact_nso_observation"}, m)
    rec = dict(query="fact_overview", parameters={"fact": "fact_nso_observation"}, version=VERSION, definition_sha256=h, compiled_sql_sha256=hashlib.sha256(sql.encode()).hexdigest())
    payload = dict(batch=BATCH, manifest_sha256=fingerprint(m), snapshots=m["outputs"], definitions=[rec])
    with patch("analytics.powerbi.load_manifest", return_value=m):
        with publication_fence(payload):
            pass
    drifted = {**m, "batch": "e" * 64}
    with patch("analytics.powerbi.load_manifest", side_effect=[m, drifted]):
        with pytest.raises(RuntimeError, match="changed during export"):
            with publication_fence(payload):
                pass


@pytest.mark.parametrize("tamper", ["checksum", "schema", "row_count", "partial"])
def test_offline_verifier_rejects_tampering(tmp_path, tamper):
    folder, _ = export_bundle(tmp_path, Client(), fence=lambda p: nullcontext())
    path = folder / "export_manifest.json"
    m = json.loads(path.read_text(encoding="utf-8"))
    if tamper == "checksum":
        (folder / "nso_national_annual.csv").write_text("wrong", encoding="utf-8")
    if tamper == "schema":
        m["outputs"]["nso_national_annual.csv"]["schema"][0]["name"] = "renamed"
    if tamper == "row_count":
        m["outputs"]["nso_national_annual.csv"]["rows"] = 7
    if tamper == "partial":
        m["status"] = "PENDING"
    path.write_text(json.dumps(m), encoding="utf-8")
    with pytest.raises(ValueError):
        verify_bundle(folder)


def test_query_allowlist_invalid_filters_fail_before_client_call():
    client = Client()
    session = ExportSession(client)
    for name, params in [("SELECT 1", {}), ("trade", {}), ("nso_observations", dict(source_table="x'; DROP", level="national", start_year=2020, end_year=2022))]:
        with pytest.raises(ValueError):
            session.query(name, **params)
    assert not client.calls


def test_no_active_streamlit_or_plotly_dependencies_and_eda_preserved():
    assert not Path("dashboard").exists() and not Path("tests/unit/dashboard").exists()
    assert len(list(Path("notebooks/analytics").glob("*.ipynb"))) in (6, 7)
    for root in ["src/analytics", "jobs/analytics", "requirements"]:
        for path in Path(root).rglob("*"):
            if path.suffix in (".py", ".txt"):
                assert "import streamlit" not in path.read_text(encoding="utf-8").lower()
