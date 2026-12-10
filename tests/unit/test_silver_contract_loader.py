"""Kiểm thử nạp và kiểm tra 9 hợp đồng YAML tầng Silver trong `contracts/silver/`."""

import pytest

from silver.engine import SilverContractLoader


def test_load_all_nine_real_contracts():
    loader = SilverContractLoader("contracts/silver")
    datasets = [
        "faostat_production", "faostat_monthly_price", "faostat_supply_utilization",
        "faostat_trade", "usda_psd", "usda_rice_yearbook",
        "worldbank_pinksheet", "thitruongnongsan", "nso",
    ]
    for name in datasets:
        c = loader.load_contract(name)
        c.validate_executable()
        assert c.status == "READY"
        assert c.business_key


def test_invalid_contracts_raise_value_error(tmp_path):
    loader = SilverContractLoader(str(tmp_path))
    (tmp_path / "empty.yaml").write_text("", encoding="utf-8")
    with pytest.raises(ValueError, match="valid dictionary"):
        loader.load_contract("empty")

    (tmp_path / "missing.yaml").write_text("dataset:\n  name: Test\n", encoding="utf-8")
    with pytest.raises(ValueError, match="source_system"):
        loader.load_contract("missing")
