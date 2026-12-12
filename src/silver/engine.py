"""Tầng Silver Engine: Đọc hợp đồng YAML, tạo SparkSession, đánh giá DQ, cách ly dead_letters và MERGE Iceberg."""

from __future__ import annotations

from datetime import datetime, timezone
from functools import reduce
import logging
import os
from pathlib import Path
import re
from typing import Any, Dict, List, Optional
import uuid
import yaml

logger = logging.getLogger("silver.engine")
ERROR_TYPE = "array<struct<rule_id:string,error_message:string,failed_column:string>>"


class SilverContract:
    """Đại diện 1 file hợp đồng `contracts/silver/<dataset>.yaml`."""

    def __init__(self, data: Dict[str, Any]):
        self._data = data
        self._validate()

    def _validate(self) -> None:
        if not isinstance(self._data, dict):
            raise ValueError("Contract data must be a valid dictionary.")
        dataset = self._data.get("dataset")
        if not isinstance(dataset, dict):
            raise ValueError("Contract is missing required field: dataset (must be a dictionary)")
        for field in ("name", "source_system", "bronze_input", "silver_output"):
            if not dataset.get(field):
                raise ValueError(f"Contract is missing required field: dataset.{field}")

        grain = self._data.get("grain")
        if not isinstance(grain, dict) or not isinstance(grain.get("business_key"), list) or not grain["business_key"]:
            raise ValueError("Contract is missing required field: grain.business_key (must be a non-empty list)")

        schema = self._data.get("schema")
        columns = schema.get("columns") if isinstance(schema, dict) else None
        if not isinstance(columns, list) or not columns:
            raise ValueError("Contract is missing required field: schema.columns (must be a non-empty list)")

        for col in columns:
            if not isinstance(col, dict) or not col.get("name") or not col.get("data_type"):
                raise ValueError(f"Contract column definition missing name or data_type: {col}")

    @property
    def dataset_name(self) -> str:
        return self._data.get("dataset", {}).get("name", "")

    @property
    def source_system(self) -> str:
        return self._data.get("dataset", {}).get("source_system", "")

    @property
    def source_id(self) -> str:
        return self._data.get("dataset", {}).get("source_id", "")

    @property
    def bronze_input(self) -> str:
        return self._data.get("dataset", {}).get("bronze_input", "")

    @property
    def silver_output(self) -> str:
        return self._data.get("dataset", {}).get("silver_output", "")

    @property
    def business_key(self) -> List[str]:
        return self._data.get("grain", {}).get("business_key", [])

    @property
    def columns(self) -> List[Dict[str, Any]]:
        return self._data.get("schema", {}).get("columns", [])

    @property
    def data_quality_rules(self) -> List[Dict[str, Any]]:
        return self._data.get("data_quality", [])

    @property
    def deduplication_strategy(self) -> str:
        return self._data.get("deduplication", {}).get("strategy", "")

    @property
    def status(self) -> str:
        return self._data.get("contract_status", "DRAFT")

    @property
    def partition_columns(self) -> List[str]:
        return self._data.get("storage", {}).get("partition_columns", [])

    def validate_executable(self) -> None:
        if self.status != "READY":
            raise ValueError(f"{self.dataset_name}: contract status is {self.status}, expected READY")
        ident = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
        for table in (self.bronze_input, self.silver_output):
            if table == "UNKNOWN" or not all(ident.fullmatch(p) for p in table.split(".")):
                raise ValueError(f"Invalid table identifier: {table}")
        names = [c["name"] for c in self.columns]
        if len(names) != len(set(names)):
            raise ValueError("Duplicate contract column names")
        for col in self.columns:
            if not ident.fullmatch(col["name"]) or col["name"].startswith("_"):
                raise ValueError(f"Invalid column name: {col['name']}")
        for key in self.business_key + self.partition_columns:
            if key not in names:
                raise ValueError(f"Key/partition column absent from schema: {key}")


class SilverContractLoader:
    def __init__(self, contract_dir: Optional[str] = None):
        self.contract_dir = str(contract_dir or Path(__file__).resolve().parents[2] / "contracts/silver")

    def load_contract(self, dataset_id: str) -> SilverContract:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", dataset_id):
            raise ValueError(f"Invalid dataset_id: {dataset_id}")
        path = os.path.join(self.contract_dir, f"{dataset_id}.yaml")
        if not os.path.exists(path):
            raise FileNotFoundError(f"Silver contract not found: {path}")
        with open(path, "r", encoding="utf-8") as f:
            return SilverContract(yaml.safe_load(f))


def get_spark_session(app_name: str = "RiceLakehouseSilver"):
    """Khởi tạo SparkSession kết nối Iceberg REST Catalog + MinIO S3A."""
    from pyspark.sql import SparkSession

    minio_endpoint = os.environ.get("MINIO_ENDPOINT", "minio:9000")
    s3_endpoint = minio_endpoint if minio_endpoint.startswith(("http://", "https://")) else f"http://{minio_endpoint}"
    access_key = os.environ.get("AWS_ACCESS_KEY_ID", "admin")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "password123")
    iceberg_uri = os.environ.get("ICEBERG_REST_URI", "http://iceberg-rest:8181")

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.shuffle.partitions", os.environ.get("SILVER_SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.defaultCatalog", "iceberg")
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "rest")
        .config("spark.sql.catalog.iceberg.uri", iceberg_uri)
        .config("spark.sql.catalog.iceberg.warehouse", "s3://warehouse")
        .config("spark.sql.catalog.iceberg.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.iceberg.s3.endpoint", s3_endpoint)
        .config("spark.sql.catalog.iceberg.s3.path-style-access", "true")
        .config("spark.sql.catalog.iceberg.s3.access-key-id", access_key)
        .config("spark.sql.catalog.iceberg.s3.secret-access-key", secret_key)
        .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )


def empty_errors():
    from pyspark.sql import functions as F
    return F.array().cast(ERROR_TYPE)


class SilverQualityEngine:
    """Đánh giá danh sách rule SQL (QUARANTINE / LOG) trên DataFrame Silver."""

    def __init__(self, dq_rules):
        self.rules = dq_rules

    def evaluate(self, df):
        from pyspark.sql import functions as F

        errors, warnings = [], []
        for rule in self.rules:
            if not rule.get("sql_expr"):
                raise ValueError(f"Missing sql_expr for rule {rule.get('rule_id')}")
            action = rule.get("action", "QUARANTINE").upper()
            passed = F.coalesce(F.expr(rule["sql_expr"]), F.lit(False))
            item = F.when(
                ~passed,
                F.struct(
                    F.lit(rule.get("rule_id", "UNKNOWN")).alias("rule_id"),
                    F.lit(rule.get("rule", "Rule failed")).alias("error_message"),
                    F.lit(rule.get("failed_column", "unknown")).alias("failed_column"),
                ),
            )
            (errors if action == "QUARANTINE" else warnings).append(item)

        def compact(items):
            return F.filter(F.array(*items).cast(ERROR_TYPE), lambda x: x.isNotNull()) if items else empty_errors()

        cast_errs = F.coalesce(F.col("_sys_cast_errors"), empty_errors()) if "_sys_cast_errors" in df.columns else empty_errors()
        return (
            df.withColumn("dq_errors", F.concat(compact(errors), cast_errs))
            .withColumn("_dq_warnings", compact(warnings))
            .drop("_sys_cast_errors")
        )

    def apply_rules(self, df):
        checked = self.evaluate(df)
        return checked.filter("size(dq_errors) = 0").drop("dq_errors"), checked.filter("size(dq_errors) > 0")


def quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def table_identifier(name: str) -> str:
    return ".".join(quote(part) for part in name.split("."))


class IcebergMergeEngine:
    """Khử trùng lặp theo business_key và MERGE INTO vào bảng Silver Iceberg."""

    def __init__(self, spark):
        self.spark = spark

    def deduplicate(self, df, business_keys, order_cols=None):
        from pyspark.sql import DataFrame, functions as F
        from pyspark.sql.window import Window

        if not business_keys:
            raise ValueError("Deduplication requires business keys")
        if type(df) is DataFrame:
            bk_h = F.xxhash64(*[F.col(quote(k)) for k in business_keys])
            if df.select(bk_h.alias("_h")).groupBy("_h").count().where("count > 1").limit(1).isEmpty():
                return df

        order_cols = order_cols if order_cols is not None else ["_ingestion_timestamp", "_source_file"]
        order = [F.col(c).desc_nulls_last() for c in order_cols if c in df.columns]
        skip = set(business_keys) | set(order_cols) | {"_silver_processed_at"}
        for field in df.schema:
            if field.name not in skip:
                val = F.to_json(F.col(field.name)) if field.dataType.typeName() in {"array", "map", "struct"} else F.col(field.name)
                order.append(val.asc_nulls_first())
        if not order:
            order = [F.lit(1).asc()]
        window = Window.partitionBy(*business_keys).orderBy(*order)
        return df.withColumn("_row_num", F.row_number().over(window)).filter(F.col("_row_num") == 1).drop("_row_num")

    def ensure_table(self, df, target_table: str, partition_columns=None) -> None:
        if self.spark.catalog.tableExists(target_table):
            return
        from pyspark.sql import functions as F

        parts = target_table.split(".")
        if len(parts) > 2:
            self.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {table_identifier('.'.join(parts[:-1]))}")
        writer = (
            df.limit(0)
            .writeTo(target_table)
            .using("iceberg")
            .tableProperty("format-version", "2")
            .tableProperty("write.parquet.compression-codec", "zstd")
        )
        if partition_columns:
            writer = writer.partitionedBy(*[F.col(c) for c in partition_columns])
        writer.create()

    def merge(self, df, target_table: str, business_keys, partition_columns=None) -> None:
        from pyspark.sql import DataFrame, functions as F

        if not business_keys or not set(business_keys).issubset(df.columns):
            raise ValueError("MERGE requires existing business keys")
        self.ensure_table(df, target_table, partition_columns)
        if df.isEmpty():
            return

        # Kiểm tra nhanh bằng xxhash64 để bỏ qua MERGE nếu dữ liệu không đổi (NOOP)
        if type(df) is DataFrame:
            cmp_cols = [F.col(quote(c)) for c in df.columns if c != "_silver_processed_at"]
            h_expr = F.xxhash64(*cmp_cols)
            left_h = df.select(h_expr.alias("_h")).groupBy("_h").count().withColumnRenamed("count", "l_cnt")
            right_h = self.spark.table(target_table).select(*df.columns).select(h_expr.alias("_h")).groupBy("_h").count().withColumnRenamed("count", "r_cnt")
            if left_h.join(right_h, "_h", "full_outer").where("coalesce(l_cnt, 0) <> coalesce(r_cnt, 0)").limit(1).isEmpty():
                return

        view = "incoming_updates_" + uuid.uuid4().hex
        df.createOrReplaceTempView(view)
        keys_sql = " AND ".join(f"t.{quote(k)} = s.{quote(k)}" for k in business_keys)
        freshness_sql = "true"
        if "_ingestion_timestamp" in df.columns:
            stamp = quote("_ingestion_timestamp")
            freshness_sql = f"(t.{stamp} IS NULL OR s.{stamp} >= t.{stamp})"
        changed_cols = [c for c in df.columns if c != "_silver_processed_at"]
        diff_sql = " OR ".join(f"NOT (t.{quote(c)} <=> s.{quote(c)})" for c in changed_cols)
        updates_sql = ", ".join(f"t.{quote(c)} = s.{quote(c)}" for c in df.columns)
        cols_sql = ", ".join(quote(c) for c in df.columns)
        vals_sql = ", ".join(f"s.{quote(c)}" for c in df.columns)
        try:
            self.spark.sql(
                f"""
                MERGE INTO {table_identifier(target_table)} t USING {quote(view)} s ON {keys_sql}
                WHEN MATCHED AND {freshness_sql} AND ({diff_sql}) THEN UPDATE SET {updates_sql}
                WHEN NOT MATCHED THEN INSERT ({cols_sql}) VALUES ({vals_sql})
                """
            )
        finally:
            self.spark.catalog.dropTempView(view)


class SilverQuarantineManager:
    """Đẩy các dòng vi phạm Data Quality vào bảng `iceberg.silver_local.dead_letters`."""

    def __init__(self, spark, target_table: str = "iceberg.silver_local.dead_letters"):
        self.spark = spark
        self.target_table = target_table

    def ensure_table(self) -> None:
        parts = self.target_table.split(".")
        if len(parts) > 2:
            self.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {table_identifier('.'.join(parts[:-1]))}")
        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {table_identifier(self.target_table)} (
                quarantine_record_id STRING, source_dataset STRING, pipeline_run_id STRING,
                detected_at TIMESTAMP, business_key_hash STRING,
                errors ARRAY<STRUCT<rule_id:STRING,error_message:STRING,failed_column:STRING>>,
                payload STRING
            ) USING iceberg PARTITIONED BY (source_dataset, days(detected_at))
            TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd')
            """
        )

    def route_quarantine(self, quarantine_df, dataset: str, run_id: str, business_keys: List[str]) -> None:
        if quarantine_df.isEmpty():
            return
        from pyspark.sql import functions as F

        self.ensure_table()
        payload = F.to_json(
            F.struct(*[F.col(c) for c in sorted(quarantine_df.columns) if c != "dq_errors"]),
            options={"ignoreNullFields": "false"},
        )
        key_json = (
            F.to_json(F.struct(*[F.col(c) for c in business_keys]), options={"ignoreNullFields": "false"})
            if business_keys
            else F.lit(None).cast("string")
        )
        letters = quarantine_df.select(
            F.sha2(F.to_json(F.struct(F.lit(dataset).alias("dataset"), payload.alias("payload"))), 256).alias("quarantine_record_id"),
            F.lit(dataset).alias("source_dataset"),
            F.lit(run_id).alias("pipeline_run_id"),
            F.current_timestamp().alias("detected_at"),
            F.sha2(key_json, 256).alias("business_key_hash"),
            F.col("dq_errors").cast(ERROR_TYPE).alias("errors"),
            payload.alias("payload"),
        ).dropDuplicates(["quarantine_record_id"])

        incoming = letters.alias("s")
        stored = self.spark.table(self.target_table).select("quarantine_record_id", "payload", "errors").alias("t")
        matched = incoming.join(stored, F.col("s.quarantine_record_id") == F.col("t.quarantine_record_id"), "left")
        exists = F.col("t.quarantine_record_id").isNotNull()
        if not matched.filter(exists & ~F.col("s.payload").eqNullSafe(F.col("t.payload"))).isEmpty():
            raise ValueError("Quarantine identity matches a different persisted payload")
        letters = matched.filter(~exists | ~F.col("s.errors").eqNullSafe(F.col("t.errors"))).select("s.*")
        if letters.isEmpty():
            return

        view = "incoming_quarantine_" + uuid.uuid4().hex
        letters.createOrReplaceTempView(view)
        try:
            self.spark.sql(
                f"""
                MERGE INTO {table_identifier(self.target_table)} t USING {quote(view)} s
                ON t.quarantine_record_id = s.quarantine_record_id
                WHEN MATCHED THEN UPDATE SET t.pipeline_run_id = s.pipeline_run_id, t.detected_at = s.detected_at, t.errors = s.errors
                WHEN NOT MATCHED THEN INSERT *
                """
            )
        finally:
            self.spark.catalog.dropTempView(view)
