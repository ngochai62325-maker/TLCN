from decimal import Decimal
import io
import json
from unittest.mock import patch

import pytest

from analytics.client import EDAClient, execute, run_query, trino_endpoint
from analytics.queries import PERIODS, compile_query, validate


def manifest():
    from gold.spec import load_spec

    return {
        "batch": "b" * 64,
        "model": "gold-20261025.1",
        "publication_status": "PUBLISHED",
        "dq": "ACCEPT",
        "context": {"inputs": {str(i): "pinned" for i in range(9)}},
        "outputs": {n: {"uuid": "verified", "snapshot_id": "123", "rows": 1} for n in load_spec()},
    }


@pytest.mark.parametrize(
    "name,params",
    [
        ("unknown", {}),
        ("catalogue", {"kind": "iceberg.silver_local"}),
        ("fact_overview", {"fact": "fact_nso_observation;DROP"}),
        ("publication", {"sql": "SELECT 1"}),
        ("nso_observations", dict(source_table="V06.12.csv", start_year=True, end_year=2024, level="national")),
        ("trade", dict(reporter="a" * 64, product="b" * 64, flow="export", start_year=1986, end_year=2024)),
        ("trade", dict(reporter="bad-key!", product="b" * 64, flow="export", start_year=2020, end_year=2024)),
        ("price_observations", dict(fact="fact_fao_trade_observation", series="a" * 64, start_period=2020, end_period=2024)),
    ],
)
def test_invalid_parameters_fail_before_query(name, params):
    with pytest.raises(ValueError):
        validate(name, params)


def test_semantic_filtering_precedes_pivot_and_binds_all_snapshots():
    p = dict(reporter="a" * 64, product="b" * 64, flow="export", start_year=2020, end_year=2024)
    sql, h = compile_query("trade", p, manifest())
    assert "FOR VERSION AS OF 123" in sql and "{{" not in sql
    assert "WHERE year_key BETWEEN 2020 AND 2024 AND product_key" in sql
    assert "reporter_geography_key='" + "a" * 64 + "'" in sql
    assert "('5910', '5922')" in sql and "LIMIT 5001" in sql
    assert h == compile_query("trade", p, manifest())[1]
    broken = manifest()
    broken["outputs"]["fact_fao_trade_observation"]["snapshot_id"] = "0"
    with pytest.raises(ValueError):
        compile_query("trade", p, broken)


@pytest.mark.parametrize("fact", PERIODS)
def test_overview_is_full_scope_aggregate_not_sample(fact):
    sql, _ = compile_query("fact_overview", {"fact": fact}, manifest())
    assert "count(value)" in sql and sql.count("LIMIT") == 1


def pages(*items):
    calls = []

    def open_page(request, timeout):
        calls.append(request)
        if request.get_method() == "DELETE":
            return io.BytesIO(b"")
        return io.BytesIO(json.dumps(items[len([c for c in calls if c.get_method() != "DELETE"]) - 1]).encode())

    return open_page, calls


def test_exact_decimal_and_empty_result():
    opener, _ = pages({"columns": [{"name": "value"}], "data": [["123456789.12345678"]], "id": "q"})
    assert execute("SELECT 1", opener=opener)["rows"] == [["123456789.12345678"]]
    opener, _ = pages({"id": "empty"})
    assert execute("SELECT 1", opener=opener)["rows"] == []


def test_overflow_cancels_instead_of_sampling():
    opener, calls = pages({"id": "q", "data": [[1]] * 5001, "nextUri": f"{trino_endpoint()}/v1/statement/q/next"})
    with pytest.raises(RuntimeError, match="overflow"):
        execute("SELECT 1", opener=opener)
    assert calls[-1].method == "DELETE"


def test_query_failure_and_foreign_polling_host_fail_closed():
    opener, _ = pages({"id": "q", "error": {"message": "failed SQL"}})
    with pytest.raises(RuntimeError, match="failed SQL"):
        execute("SELECT 1", opener=opener)
    opener, _ = pages({"nextUri": "http://foreign:8080/x"})
    with pytest.raises(RuntimeError, match="polling"):
        execute("SELECT 1", opener=opener)


def test_time_budget():
    opener, _ = pages({"id": "q"})
    times = iter([0, 16])
    with pytest.raises(TimeoutError):
        execute("SELECT 1", opener=opener, clock=lambda: next(times))


def test_byte_budget_and_decimal_json_precision():
    with pytest.raises(RuntimeError, match="byte budget"):
        execute("SELECT 1", opener=lambda *a, **k: io.BytesIO(b"x" * (5 * 1024 * 1024 + 1)))
    body = b'{"columns":[{"name":"v"}],"data":[[123456789.12345678]],"id":"q"}'
    assert execute("SELECT 1", opener=lambda *a, **k: io.BytesIO(body))["rows"][0][0] == Decimal("123456789.12345678")


def test_invalid_date_rejected():
    with pytest.raises(ValueError):
        validate("price_observations", dict(fact="fact_price_monthly", series="a" * 64, start_period=202413, end_period=202501))


def test_unpublished_manifest_never_executes_sql():
    with patch("analytics.client.load_manifest", side_effect=RuntimeError("Gold batch not published")), patch("analytics.client.execute") as sql:
        with pytest.raises(RuntimeError, match="not published"):
            run_query("publication", {})
        sql.assert_not_called()


def test_run_query_and_eda_client_pin_batch():
    m = manifest()
    with patch("analytics.client.load_manifest", return_value=m):
        res = run_query("publication", {})
        assert res["cache"] == "DISABLED" and len(res["rows"]) == 17
        with pytest.raises(RuntimeError, match="Publication changed"):
            run_query("publication", {}, expected_batch="0" * 64)

        client = EDAClient()
        df = client.query("publication")
        assert len(df) == 17 and client.batch == m["batch"]
        with patch("analytics.client.execute", return_value={"columns": [{"name": "rows"}], "rows": [[42]], "query_id": "q1", "http_bytes": 64, "query_seconds": 0.01, "stats": {}}):
            df_ov = client.query("fact_overview", fact="fact_nso_observation")
        assert list(df_ov["rows"]) == [42]
