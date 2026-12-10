"""Kiểm thử 5 nhóm Adapter đọc CSV, ZIP, thư mục NSO, HTML/XLS USDA và Excel đa dòng World Bank."""

import zipfile
import openpyxl
import pandas as pd
import pytest

from ingestion.adapters.faostat_bulk_adapter import FaostatBulkAdapter
from ingestion.adapters.nso_adapter import NsoVietnamAdapter
from ingestion.adapters.thitruongnongsan_adapter import ThitruongNongsanAdapter
from ingestion.adapters.usda_adapter import UsdaPsdAdapter, UsdaRiceYearbookAdapter
from ingestion.adapters.worldbank_adapter import WorldBankAdapter
from ingestion.core.config import SourceConfig
from ingestion.core.enums import ArtifactFormat, LoadStrategy, SourceType
from ingestion.utils.error_classifier import DataQualityError, SchemaError


def _cfg(source_id, path, fmt=ArtifactFormat.CSV, expected_columns=None, extra=None):
    return SourceConfig(
        source_id=source_id,
        provider="TEST",
        dataset="TEST",
        source_type=SourceType.LOCAL_FILE,
        load_strategy=LoadStrategy.FULL,
        format=fmt,
        local_path=str(path),
        chunk_size=2,
        expected_columns=expected_columns,
        extra=extra or {},
    )


def test_faostat_adapter_reads_csv_chunks_and_zip(tmp_path):
    csv_file = tmp_path / "prod.csv"
    csv_file.write_text("Area,Item,Value\nViet Nam,Rice,100\nThailand,Rice,80\nIndia,Rice,120\n", encoding="utf-8")
    adapter = FaostatBulkAdapter()
    assert adapter.check_readiness(_cfg("faostat_production", csv_file)).ready
    chunks = list(adapter.extract_full(_cfg("faostat_production", csv_file, expected_columns=["Area", "Value"]), str(tmp_path)))
    assert [c.record_count for c in chunks] == [2, 1]

    zip_file = tmp_path / "prod.zip"
    with zipfile.ZipFile(zip_file, "w") as zf:
        zf.write(csv_file, arcname="prod.csv")
    z_chunks = list(adapter.extract_full(_cfg("faostat_production", zip_file), str(tmp_path / "out")))
    assert sum(c.record_count for c in z_chunks) == 3

    with pytest.raises(SchemaError, match="Missing required columns"):
        list(adapter.extract_full(_cfg("faostat_production", csv_file, expected_columns=["NonExistent"]), str(tmp_path)))


def test_nso_adapter_reads_multifile_union_and_encodings(tmp_path):
    (tmp_path / "V06.12.csv").write_text("Năm,Tổng diện tích\n2023,7100\n", encoding="utf-8-sig")
    (tmp_path / "V06.13.csv").write_text("Tỉnh/thành phố,2023\nAn Giang,620\n", encoding="utf-8")
    adapter = NsoVietnamAdapter()
    assert adapter.check_readiness(_cfg("nso", tmp_path)).ready
    chunks = list(adapter.extract_full(_cfg("nso", tmp_path), str(tmp_path)))
    assert len(chunks) == 2
    assert list(chunks[0].data.columns) == list(chunks[1].data.columns)
    assert set(chunks[0].data["_source_file"]) == {"V06.12.csv"}


def test_thitruongnongsan_adapter_reads_excel_sheet(tmp_path):
    xlsx = tmp_path / "price_luagao.xlsx"
    pd.DataFrame({"Ngày": ["1/2/2024 12:00:00 AM"], "Giá": ["14,500"]}).to_excel(xlsx, sheet_name="price_lua_gao", index=False)
    adapter = ThitruongNongsanAdapter()
    assert adapter.check_readiness(_cfg("thitruongnongsan", xlsx, ArtifactFormat.EXCEL)).ready
    chunks = list(adapter.extract_full(_cfg("thitruongnongsan", xlsx, ArtifactFormat.EXCEL, expected_columns=["Ngày", "Giá"]), str(tmp_path)))
    assert len(chunks) == 1 and chunks[0].record_count == 1


def test_usda_adapters_csv_and_html_masquerading_as_xls(tmp_path):
    csv_file = tmp_path / "yearbook.csv"
    csv_file.write_text("YEAR,VALUE\n2024,550\n", encoding="utf-8")
    yb = UsdaRiceYearbookAdapter()
    assert yb.check_readiness(_cfg("usda_rice_yearbook", csv_file)).ready
    assert list(yb.extract_full(_cfg("usda_rice_yearbook", csv_file), str(tmp_path)))[0].record_count == 1

    html_xls = tmp_path / "usda.xls"
    html_xls.write_text("<html><body><table><tr><th>Country</th><th>2023/2024</th></tr><tr><td>Vietnam</td><td>43000</td></tr></table></body></html>", encoding="utf-8")
    psd = UsdaPsdAdapter()
    assert psd.detect_file_format(str(html_xls)) == "HTML"
    assert psd.check_readiness(_cfg("usda_psd", html_xls)).ready
    chunks = list(psd.extract_full(_cfg("usda_psd", html_xls), str(tmp_path)))
    assert chunks[0].record_count == 1 and chunks[0].data.iloc[0]["Country"] == "Vietnam"


def test_worldbank_adapter_merges_two_header_rows(tmp_path):
    xlsx = tmp_path / "pinksheet.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Monthly Prices"
    for _ in range(4):
        ws.append(["Title"])
    ws.append([None, "Rice, Thai 5%", "Rice, Viet Namese 5%"])
    ws.append([None, "($/mt)", "($/mt)"])
    ws.append(["2024M01", 660, 640])
    wb.save(xlsx)

    adapter = WorldBankAdapter()
    assert adapter.check_readiness(_cfg("worldbank_pinksheet", xlsx, ArtifactFormat.EXCEL)).ready
    chunks = list(adapter.extract_full(_cfg("worldbank_pinksheet", xlsx, ArtifactFormat.EXCEL), str(tmp_path)))
    assert chunks[0].record_count == 1
    assert "Rice, Thai 5% ($/mt)" in chunks[0].data.columns
    assert chunks[0].data.iloc[0]["Period"] == "2024M01"

    bad_wb = tmp_path / "empty.xlsx"
    openpyxl.Workbook().save(bad_wb)
    assert not adapter.check_readiness(_cfg("worldbank_pinksheet", bad_wb, ArtifactFormat.EXCEL)).ready
    with pytest.raises(DataQualityError):
        list(adapter.extract_full(_cfg("worldbank_pinksheet", bad_wb, ArtifactFormat.EXCEL), str(tmp_path)))
