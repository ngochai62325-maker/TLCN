"""Kiểm thử chống ghi trùng chunk trên Iceberg và kiểm tra tham số định danh."""

from types import SimpleNamespace
from unittest.mock import MagicMock
import pandas as pd
import pyarrow as pa
import pytest

from ingestion.storage.bronze_writer import BronzeIcebergWriter, TECHNICAL_METADATA_COLUMNS


class _FakeTable:
    def __init__(self, proposed):
        self.proposed = proposed
        self.rows = proposed.slice(0, 0)
        self.commits = 0

    def load_table(self, name):
        return self

    def current_snapshot(self):
        return SimpleNamespace(snapshot_id=self.commits or None)

    def scan(self, **kwargs):
        return SimpleNamespace(to_arrow=lambda: self.rows)

    def append(self, rows):
        self.commits += 1
        self.rows = rows


def test_commit_chunk_skips_if_chunk_already_exists():
    proposed = pa.table({"_ingestion_run_id": ["r1"] * 2, "_ingestion_chunk_id": [0] * 2, "value": [10, 20]})
    catalog = _FakeTable(proposed)
    assert BronzeIcebergWriter._commit_chunk(catalog, "bronze.test", proposed, "r1", 0) == 2
    assert BronzeIcebergWriter._commit_chunk(catalog, "bronze.test", proposed, "r1", 0) == 2
    assert catalog.commits == 1


def test_invalid_run_or_chunk_id_rejected():
    writer = BronzeIcebergWriter()
    df = pd.DataFrame({"value": [1]})
    for run_id, chunk_id in [("", 0), ("r1", -1), ("r1", "bad")]:
        with pytest.raises(ValueError):
            writer.write_chunk("test", df, run_id, "b1", "sha", chunk_id)


def test_write_chunk_requires_native_catalog():
    writer = BronzeIcebergWriter()
    writer.ensure_table = MagicMock(return_value="iceberg.bronze.test")
    writer.execute_query = MagicMock(return_value=([], [["value", "VARCHAR"], *[[c, "VARCHAR"] for c in TECHNICAL_METADATA_COLUMNS]]))
    writer.get_iceberg_catalog = lambda: None
    with pytest.raises(RuntimeError, match="unavailable"):
        writer.write_chunk("test", pd.DataFrame({"value": ["raw"]}), "r1", "b1", "sha", 0)
