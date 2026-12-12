"""Kiểm thử logic khóa địa lý và đối soát chéo số liệu NSO V06.12–V06.24 (không cần PySpark)."""

from decimal import Decimal
import pytest

from silver.transformers import nso


def _obs(table, geo, year, measure, season, value):
    return dict(
        zip(nso.NsoTransformer.business_keys, (table, nso.source_geography_key(geo), year, measure, season, "quantity")),
        value_source=Decimal(value),
    )


def test_source_geography_key_is_deterministic():
    k1 = nso.source_geography_key("Hà Tây")
    assert k1 == nso.source_geography_key("Hà Tây")
    assert k1 != nso.source_geography_key("Hà Nội")
    assert nso.source_geography_key(None) == "__national_table_scope__"


def test_discrepancy_evidence_cross_table_and_seasonal_bounds():
    policy = nso.NsoTransformer().metadata["diagnostic_policy"]
    rows = [_obs("V06.12.csv", None, 2021, "area", "annual", "7238.8"),
            _obs("V06.13.csv", "C? NU?C", 2021, "area", "annual", "7238.9")]
    assert all(v[0]["rule_id"] == "NSO_CROSS_TABLE" for v in nso.discrepancy_evidence(rows, policy).values())

    seasonal = [_obs("V06.12.csv", None, 2024, "production", "annual", "3.3")] + [
        _obs("V06.12.csv", None, 2024, "production", s, "1.0") for s in ("winter_spring", "summer_autumn", "main_season")
    ]
    assert nso.discrepancy_evidence(seasonal, policy)
    seasonal[0]["value_source"] = Decimal("3.2")
    assert not nso.discrepancy_evidence(seasonal, policy)

    yield_rows = [
        _obs("V06.13.csv", "Hà Nội", 2021, "area", "annual", "10.0"),
        _obs("V06.14.csv", "Hà Nội", 2021, "yield", "annual", "90.0"),
        _obs("V06.15.csv", "Hà Nội", 2021, "production", "annual", "50.0"),
    ]
    yield_ev = nso.discrepancy_evidence(yield_rows, policy)
    assert yield_ev and yield_ev[next(iter(yield_ev))][0]["detail"]["reported_yield_half_step"] == "0.05"
