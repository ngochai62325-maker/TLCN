"""Kiểm thử đọc & kiểm tra cấu hình 9 nguồn trong `config/ingestion/source_registry.yaml`."""

import pytest

from ingestion.config.registry import RegistryValidationError, SourceRegistry
from ingestion.core.enums import LoadStrategy, SourceType


def test_load_real_nine_sources():
    registry = SourceRegistry("config/ingestion/source_registry.yaml")
    registry.load()
    sources = registry.get_all_sources(enabled_only=True)
    assert len(sources) == 9
    expected = {
        "faostat_production", "faostat_monthly_price", "faostat_trade",
        "faostat_supply_utilization", "nso", "usda_rice_yearbook",
        "usda_psd", "worldbank_pinksheet", "thitruongnongsan",
    }
    assert set(sources.keys()) == expected
    assert all(cfg.source_type == SourceType.LOCAL_FILE for cfg in sources.values())
    assert all(cfg.load_strategy == LoadStrategy.FULL for cfg in sources.values())


def test_get_source_by_alias_and_missing():
    registry = SourceRegistry("config/ingestion/source_registry.yaml")
    registry.load()
    assert registry.get_source("faostat_price").source_id == "faostat_monthly_price"
    assert registry.has_source("nso_vietnam")
    with pytest.raises(Exception, match="not found"):
        registry.get_source("unknown_source")


def test_reject_duplicate_keys_and_invalid_incremental(tmp_path):
    dup_yaml = tmp_path / "dup.yaml"
    dup_yaml.write_text("sources:\n  s1:\n    provider: P\n  s1:\n    provider: P\n", encoding="utf-8")
    with pytest.raises(RegistryValidationError, match="Duplicate"):
        SourceRegistry(str(dup_yaml)).load()

    inc_yaml = tmp_path / "inc.yaml"
    inc_yaml.write_text(
        "sources:\n  s1:\n    provider: P\n    dataset: D\n    source_type: LOCAL_FILE\n    load_strategy: INCREMENTAL\n    format: CSV\n    local_path: a.csv\n",
        encoding="utf-8",
    )
    with pytest.raises(RegistryValidationError, match="watermark_column"):
        SourceRegistry(str(inc_yaml)).load()


def test_reject_missing_required_fields(tmp_path):
    bad_yaml = tmp_path / "bad.yaml"
    bad_yaml.write_text("sources:\n  s1:\n    dataset: D\n", encoding="utf-8")
    with pytest.raises(RegistryValidationError, match="provider"):
        SourceRegistry(str(bad_yaml)).load()
