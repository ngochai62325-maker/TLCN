"""Kiểm thử bảo toàn schema Bronze: chặn trùng tên cột, rơi cột mới và ép kiểu mất dữ liệu."""

from types import SimpleNamespace
from unittest.mock import MagicMock
import pandas as pd
import pytest

from ingestion.storage.bronze_writer import BronzeIcebergWriter, TECHNICAL_METADATA_COLUMNS
from ingestion.utils.error_classifier import SchemaError


def test_column_collision_and_missing_column_rejected():
    writer = BronzeIcebergWriter()
    with pytest.raises(SchemaError, match="collision"):
        writer.write_chunk("nso", pd.DataFrame({"A B": [1], "A_B": [2]}), "r1", "b1", "sha", 0)

    schema = SimpleNamespace(fields=[SimpleNamespace(name="nam")])
    with pytest.raises(SchemaError, match="col_2024"):
        writer._dataframe_to_arrow(pd.DataFrame({"nam": [None], "col_2024": ["123"]}), schema)


@pytest.mark.parametrize("bad_val", ["broken", "1.5", "9223372036854775808"])
def test_lossy_numeric_coercion_rejected(monkeypatch, bad_val):
    writer = BronzeIcebergWriter()
    monkeypatch.setattr(writer, "ensure_table", lambda *a: "iceberg.bronze.test")
    monkeypatch.setattr(
        writer, "execute_query",
        MagicMock(return_value=([], [["value", "BIGINT"], *[[c, "VARCHAR"] for c in TECHNICAL_METADATA_COLUMNS]])),
    )
    with pytest.raises(SchemaError, match="refusing lossy coercion"):
        writer.write_chunk("test", pd.DataFrame({"value": [bad_val]}), "r1", "b1", "sha", 0)
