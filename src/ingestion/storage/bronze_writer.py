"""Ghi dữ liệu thô (DataFrame) thành bảng Apache Iceberg tầng Bronze qua PyIceberg + Trino."""

from __future__ import annotations

import gc
import os
import re
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import requests

from ingestion.utils.error_classifier import SchemaError

# Vá tương thích pyiceberg 0.12+ khi chạy với pyarrow < 18.0
try:
    import inspect
    import pyarrow.parquet as _pq
    import pyarrow.types as _pat

    if "store_decimal_as_integer" not in inspect.signature(_pq.ParquetWriter.__init__).parameters:
        _orig_pq_init = _pq.ParquetWriter.__init__

        def _compat_pq_init(self, *args, **kwargs):
            kwargs.pop("store_decimal_as_integer", None)
            return _orig_pq_init(self, *args, **kwargs)

        _pq.ParquetWriter.__init__ = _compat_pq_init
    if not hasattr(_pat, "is_string_view"):
        _pat.is_string_view = lambda t: False
    if not hasattr(_pat, "is_binary_view"):
        _pat.is_binary_view = lambda t: False
except Exception:
    pass


# 8 cột metadata kỹ thuật bắt buộc gắn vào mọi bảng Bronze
TECHNICAL_METADATA_COLUMNS: Dict[str, str] = {
    "_ingestion_run_id": "VARCHAR",
    "_ingestion_batch_id": "VARCHAR",
    "_ingestion_chunk_id": "BIGINT",
    "_ingestion_timestamp": "TIMESTAMP(6) WITH TIME ZONE",
    "_source_id": "VARCHAR",
    "_source_file": "VARCHAR",
    "_source_checksum": "VARCHAR",
    "_source_snapshot_id": "BIGINT",
}


def sanitize_column_name(col: str) -> str:
    """Chuẩn hóa tên cột về chữ thường, chỉ giữ a-z, 0-9 và dấu gạch dưới."""
    cleaned = re.sub(r"[^a-zA-Z0-9_]", "_", str(col).strip())
    cleaned = re.sub(r"_+", "_", cleaned)
    if cleaned and cleaned[0].isdigit():
        cleaned = f"col_{cleaned}"
    return cleaned.lower()


class BronzeIcebergWriter:
    def __init__(
        self,
        trino_host: Optional[str] = None,
        trino_port: Optional[int] = None,
        trino_user: str = "admin",
        catalog: str = "iceberg",
        schema: str = "bronze",
        iceberg_rest_uri: Optional[str] = None,
        minio_endpoint: Optional[str] = None,
        minio_access_key: Optional[str] = None,
        minio_secret_key: Optional[str] = None,
        minio_region: str = "us-east-1",
    ) -> None:
        self.host = trino_host or os.environ.get("TRINO_HOST", "localhost")
        self.port = trino_port or int(os.environ.get("TRINO_PORT", "8088"))
        self.user = trino_user
        self.catalog = catalog
        self.schema = schema
        self.base_url = f"http://{self.host}:{self.port}/v1/statement"

        rest_host = os.environ.get("ICEBERG_REST_HOST") or ("iceberg-rest" if self.host == "trino" else "localhost")
        rest_port = os.environ.get("ICEBERG_REST_PORT", "8181")
        self.rest_uri = iceberg_rest_uri or os.environ.get("ICEBERG_REST_URI", f"http://{rest_host}:{rest_port}")

        endpoint = minio_endpoint or os.environ.get("MINIO_ENDPOINT", "localhost:9000")
        self.minio_endpoint = endpoint if endpoint.startswith(("http://", "https://")) else f"http://{endpoint}"
        self.s3_access_key = minio_access_key or os.environ.get("MINIO_ROOT_USER", "admin")
        self.s3_secret_key = minio_secret_key or os.environ.get("MINIO_ROOT_PASSWORD", "password123")
        self.s3_region = minio_region
        self._iceberg_catalog = None

    def get_iceberg_catalog(self) -> Any:
        if self._iceberg_catalog is None:
            try:
                from pyiceberg.catalog import load_catalog

                self._iceberg_catalog = load_catalog(
                    self.catalog,
                    **{
                        "type": "rest",
                        "uri": self.rest_uri,
                        "s3.endpoint": self.minio_endpoint,
                        "s3.access-key-id": self.s3_access_key,
                        "s3.secret-access-key": self.s3_secret_key,
                        "s3.path-style-access": "true",
                        "s3.region": self.s3_region,
                    },
                )
            except Exception:
                return None
        return self._iceberg_catalog

    def execute_query(self, sql: str) -> Tuple[List[str], List[List[Any]]]:
        headers = {"X-Trino-User": self.user, "X-Trino-Catalog": self.catalog, "X-Trino-Schema": self.schema}
        resp = requests.post(self.base_url, headers=headers, data=sql.encode("utf-8"), timeout=60)
        if resp.status_code != 200 or not resp.text:
            raise RuntimeError(f"Trino query failed HTTP {resp.status_code}: {resp.text}")
        res = resp.json()
        columns, rows = [], []
        while True:
            if "columns" in res and not columns:
                columns = [c["name"] for c in res["columns"]]
            if "data" in res:
                rows.extend(res["data"])
            if "error" in res:
                raise RuntimeError(f"Trino query failed: {res['error'].get('message')}")
            if "nextUri" not in res:
                break
            nxt = requests.get(res["nextUri"], headers=headers, timeout=60)
            if not nxt.text:
                time.sleep(0.1)
                continue
            res = nxt.json()
        return columns, rows

    def ensure_schema(self) -> None:
        cat = self.get_iceberg_catalog()
        if cat is not None:
            try:
                cat.create_namespace_if_not_exists(self.schema)
            except Exception:
                pass
        try:
            self.execute_query(f"CREATE SCHEMA IF NOT EXISTS {self.catalog}.{self.schema}")
        except Exception:
            pass

    @staticmethod
    def _map_dtype_to_trino(dtype: Any) -> str:
        s = str(dtype).lower()
        if "int64" in s or "int32" in s:
            return "BIGINT"
        if "int" in s:
            return "INTEGER"
        if "float" in s or "double" in s:
            return "DOUBLE"
        if "bool" in s:
            return "BOOLEAN"
        if "datetime" in s:
            return "TIMESTAMP(6) WITH TIME ZONE"
        return "VARCHAR"

    @staticmethod
    def _validate_schema_columns(incoming: List[str], existing: List[str], table_name: str = "Bronze") -> None:
        if len(incoming) != len(set(incoming)):
            raise SchemaError(f"{table_name}: column sanitization collision; refusing lossy write")
        missing = sorted(set(incoming) - set(existing))
        if missing:
            raise SchemaError(f"{table_name}: schema lacks incoming columns {missing}")

    @staticmethod
    def _validate_numeric_values(df: pd.DataFrame, schema_types: Dict[str, str]) -> None:
        for name, dtype in schema_types.items():
            if name not in df:
                continue
            kind = dtype.upper()
            is_int = any(t in kind for t in ("BIGINT", "INTEGER", "SMALLINT", "TINYINT"))
            if not (is_int or any(t in kind for t in ("DOUBLE", "REAL", "FLOAT", "DECIMAL"))):
                continue
            try:
                vals = pd.to_numeric(df[name].dropna(), errors="raise")
                if is_int:
                    bits = 64 if "BIGINT" in kind else 16 if "SMALLINT" in kind else 8 if "TINYINT" in kind else 32
                    if ((vals % 1 != 0) | (vals < -(2 ** (bits - 1))) | (vals >= 2 ** (bits - 1))).any():
                        raise ValueError("fractional or out-of-range integer")
            except (ValueError, TypeError, OverflowError) as exc:
                raise SchemaError(f"{name}: raw values do not fit {dtype}; refusing lossy coercion") from exc

    def ensure_table(self, source_id: str, df: pd.DataFrame) -> str:
        incoming = [sanitize_column_name(c) for c in df.columns]
        self._validate_schema_columns(incoming, incoming)
        if any(not c for c in incoming):
            raise SchemaError("Empty sanitized source column")
        self.ensure_schema()

        table_name = sanitize_column_name(source_id)
        full_table = f"{self.catalog}.{self.schema}.{table_name}"
        cat = self.get_iceberg_catalog()
        if cat is not None and cat.table_exists(f"{self.schema}.{table_name}"):
            tbl = cat.load_table(f"{self.schema}.{table_name}")
            self._validate_schema_columns(incoming, [f.name for f in tbl.schema().fields], full_table)
            return full_table

        try:
            _, existing_rows = self.execute_query(f"DESCRIBE {full_table}")
            self._validate_schema_columns(incoming, [str(r[0]) for r in existing_rows], full_table)
            return full_table
        except RuntimeError as exc:
            if "does not exist" not in str(exc).lower() and "not found" not in str(exc).lower():
                raise

        col_defs = []
        for col in df.columns:
            clean = sanitize_column_name(col)
            if clean not in TECHNICAL_METADATA_COLUMNS:
                col_defs.append(f'"{clean}" {self._map_dtype_to_trino(df[col].dtype)}')
        for meta_col, sql_type in TECHNICAL_METADATA_COLUMNS.items():
            col_defs.append(f'"{meta_col}" {sql_type}')

        create_sql = f"CREATE TABLE IF NOT EXISTS {full_table} (\n    " + ",\n    ".join(col_defs) + "\n)"
        for attempt in range(5):
            try:
                self.execute_query(create_sql)
                break
            except Exception:
                if attempt == 4:
                    raise
                time.sleep(0.5 * (2**attempt))
        return full_table

    def _dataframe_to_arrow(self, df: pd.DataFrame, iceberg_schema: Any) -> Any:
        import pyarrow as pa
        from pyiceberg.types import (
            BooleanType, DateType, DoubleType, FloatType, IntegerType, LongType, StringType, TimestampType, TimestamptzType,
        )

        self._validate_schema_columns(list(df.columns), [f.name for f in iceberg_schema.fields])
        type_map = {
            BooleanType: pa.bool_(), IntegerType: pa.int32(), LongType: pa.int64(),
            FloatType: pa.float32(), DoubleType: pa.float64(), DateType: pa.date32(),
            TimestampType: pa.timestamp("us", tz="UTC"), TimestamptzType: pa.timestamp("us", tz="UTC"),
        }

        clean_df = df.copy()
        arrow_fields = []
        for f in iceberg_schema.fields:
            col = f.name
            pa_type = next((v for k, v in type_map.items() if isinstance(f.field_type, k)), pa.string())
            arrow_fields.append((col, pa_type))
            if col not in clean_df.columns:
                clean_df[col] = None
            if isinstance(f.field_type, LongType):
                clean_df[col] = pd.to_numeric(clean_df[col], errors="raise").astype("Int64")
            elif isinstance(f.field_type, IntegerType):
                clean_df[col] = pd.to_numeric(clean_df[col], errors="raise").astype("Int32")
            elif isinstance(f.field_type, DoubleType):
                clean_df[col] = pd.to_numeric(clean_df[col], errors="raise").astype("float64")
            elif isinstance(f.field_type, FloatType):
                clean_df[col] = pd.to_numeric(clean_df[col], errors="raise").astype("float32")
            elif isinstance(f.field_type, (TimestampType, TimestamptzType)):
                clean_df[col] = pd.to_datetime(clean_df[col], utc=True, format="mixed")
            elif isinstance(f.field_type, BooleanType):
                clean_df[col] = clean_df[col].astype("boolean")
            elif isinstance(f.field_type, DateType):
                clean_df[col] = pd.to_datetime(clean_df[col]).dt.date
            elif isinstance(f.field_type, StringType):
                clean_df[col] = clean_df[col].where(clean_df[col].notna(), None).astype("string")

        ordered = [f.name for f in iceberg_schema.fields]
        return pa.Table.from_pandas(clean_df[ordered], schema=pa.schema(arrow_fields), preserve_index=False)

    def write_chunk(
        self,
        source_id: str,
        chunk_df: pd.DataFrame,
        run_id: str,
        batch_id: str,
        source_checksum: str,
        chunk_id: int,
        source_snapshot_id: Optional[int] = None,
        source_file: str = "",
    ) -> int:
        if chunk_df.empty:
            return 0
        if not run_id:
            raise ValueError("_ingestion_run_id is required")
        if not isinstance(chunk_id, int) or chunk_id < 0:
            raise ValueError("_ingestion_chunk_id must be a non-negative integer")

        df = chunk_df.copy()
        per_file_name = df.pop("_source_file") if "_source_file" in df.columns else None
        per_file_chk = df.pop("_source_checksum") if "_source_checksum" in df.columns else None

        df.rename(columns={c: sanitize_column_name(c) for c in df.columns}, inplace=True)
        if len(df.columns) != len(set(df.columns)):
            raise SchemaError("Bronze column sanitization collision")

        df["_ingestion_run_id"] = run_id
        df["_ingestion_batch_id"] = batch_id
        df["_ingestion_chunk_id"] = chunk_id
        df["_ingestion_timestamp"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f UTC")
        df["_source_id"] = source_id
        df["_source_file"] = per_file_name if per_file_name is not None else source_file
        df["_source_checksum"] = per_file_chk if per_file_chk is not None else source_checksum
        df["_source_snapshot_id"] = source_snapshot_id

        full_table = self.ensure_table(source_id, chunk_df)
        table_name = sanitize_column_name(source_id)
        _, schema_rows = self.execute_query(f"DESCRIBE {full_table}")
        self._validate_schema_columns(list(df.columns), [str(r[0]) for r in schema_rows], full_table)
        self._validate_numeric_values(df, {str(r[0]): str(r[1]) for r in schema_rows})

        cat = self.get_iceberg_catalog()
        if cat is None:
            raise RuntimeError("Native PyIceberg catalog unavailable")

        table = cat.load_table(f"{self.schema}.{table_name}")
        try:
            arrow_table = self._dataframe_to_arrow(df, table.schema())
        except (ValueError, TypeError, OverflowError) as exc:
            raise SchemaError("Arrow conversion failed before write") from exc
        del df

        try:
            return self._commit_chunk(cat, f"{self.schema}.{table_name}", arrow_table, run_id, chunk_id)
        finally:
            if getattr(arrow_table, "num_rows", 0) >= 5000:
                del arrow_table
                gc.collect()

    @staticmethod
    def _commit_chunk(catalog, table_name: str, proposed, run_id: str, chunk_id: int) -> int:
        condition = "_ingestion_run_id = '" + run_id.replace("'", "''") + f"' AND _ingestion_chunk_id = {chunk_id}"
        table = catalog.load_table(table_name)
        snapshot = table.current_snapshot()
        existing = table.scan(snapshot_id=snapshot.snapshot_id if snapshot else None, row_filter=condition).to_arrow()
        if existing.num_rows > 0:
            return existing.num_rows
        table.append(proposed)
        return proposed.num_rows

    def verify_run(self, source_id: str, run_id: str, expected_records: int) -> Dict[str, Any]:
        cat = self.get_iceberg_catalog()
        if cat is None:
            raise RuntimeError("PyIceberg catalog unavailable")
        table = cat.load_table(f"{self.schema}.{sanitize_column_name(source_id)}")
        snapshot = table.current_snapshot()
        if snapshot is None:
            raise RuntimeError("No committed Bronze snapshot")
        rows = table.scan(
            snapshot_id=snapshot.snapshot_id,
            row_filter="_ingestion_run_id = '" + run_id.replace("'", "''") + "'",
        ).select("_source_id").to_arrow()
        if rows.num_rows != expected_records:
            raise RuntimeError(f"Bronze row count mismatch for {source_id}: {rows.num_rows} != {expected_records}")
        return {
            "uuid": str(table.metadata.table_uuid),
            "snapshot_id": str(snapshot.snapshot_id),
            "metadata_location": table.metadata_location,
            "run_id": run_id,
            "rows": rows.num_rows,
        }

    def get_row_count(self, source_id: str) -> int:
        try:
            _, data = self.execute_query(f"SELECT COUNT(*) FROM {self.catalog}.{self.schema}.{sanitize_column_name(source_id)}")
            return int(data[0][0]) if data else 0
        except Exception:
            return 0

    def cleanup_run(self, source_id: str, run_id: str) -> None:
        if not run_id or not str(run_id).strip():
            raise ValueError("_ingestion_run_id cannot be empty")
        full_table = f"{self.catalog}.{self.schema}.{sanitize_column_name(source_id)}"
        try:
            self.execute_query(f"DELETE FROM {full_table} WHERE _ingestion_run_id = '{run_id}'")
        except Exception as exc:
            if "does not exist" not in str(exc).lower() and "not found" not in str(exc).lower():
                raise
