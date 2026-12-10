"""Kiểm thử PySpark cho 5 nhóm Silver transformers (trade, usda_psd, usda_rice_yearbook, worldbank, thitruongnongsan)."""

from decimal import Decimal
import pytest
from pyspark.sql import SparkSession

from silver.transformers.faostat_trade import FaostatTradeTransformer
from silver.transformers.thitruongnongsan import ThitruongnongsanTransformer
from silver.transformers.usda_psd import UsdaPsdTransformer
from silver.transformers.usda_rice_yearbook import UsdaRiceYearbookTransformer
from silver.transformers.worldbank_pinksheet import WorldbankPinksheetTransformer


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[1]").appName("test_silver_transformers").config("spark.ui.enabled", "false").getOrCreate()
    yield s
    s.stop()


def test_faostat_trade_normalizes_m49_cpc_and_units(spark):
    df = spark.createDataFrame([("252", "156", "113", "5910", "Export quantity", "t", "100")],
                               ["reporter_country_code_m49_", "partner_country_code_m49_", "item_code_cpc_", "element_code", "element_name", "unit", "value"])
    out = FaostatTradeTransformer().preprocess(df).collect()[0]
    assert out["item_code_cpc_"] == "0113" and out["unit"] == "tonne"


def test_usda_and_worldbank_and_ipsard_transformers(spark):
    psd = spark.createDataFrame([("Vietnam", "Milling Rate (.9999)", "(Ratio)", "7000")], ["country_name", "attribute", "unit_description", "col_2023_2024"])
    psd_out = UsdaPsdTransformer().preprocess(psd).collect()[0]
    assert psd_out["unit_description"] == "fraction" and Decimal(psd_out["value"]) == Decimal("0.7")

    yb = spark.createDataFrame([("DOLLARS PER METRIC TON", "500")], ["unit_description", "value"])
    assert UsdaRiceYearbookTransformer().preprocess(yb).collect()[0]["unit_description"] == "USD/tonne"

    wb = spark.createDataFrame([("2024M01", "650")], ["period", "rice_thai_5_mt"])
    wb_out = WorldbankPinksheetTransformer().preprocess(wb).collect()[0]
    assert wb_out["unit"] == "USD/tonne" and wb_out["year"] == 2024 and wb_out["month"] == 1

    vn = spark.createDataFrame(
        [("1/2/2024 12:00:00 AM", "14,500", "vnđ/kg", "vnđ", "Gạo", "An Giang", "Tại kho", "IPSARD")],
        ["ng_y", "gi_", "n_v_t_nh", "lo_i_ti_n", "t_n_m_t_h_ng", "th_tr_ng", "lo_i_gi_", "ngu_n"],
    )
    vn_out = ThitruongnongsanTransformer().preprocess(vn).collect()[0]
    assert vn_out["gi_"] == "14500" and vn_out["n_v_t_nh"] == "VND/kg"
