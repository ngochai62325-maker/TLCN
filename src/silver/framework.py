"""Khung xử lý tầng Silver 5 bước tuần tự: Đọc Bronze -> Transform -> DQ -> Quarantine -> Merge Silver."""

from __future__ import annotations

import copy
from dataclasses import dataclass
from datetime import datetime, timezone
import importlib
import json
import os
from pathlib import Path
from typing import Optional, Protocol, runtime_checkable
import urllib.error
import urllib.request

from ingestion.storage.bronze_writer import sanitize_column_name
from silver.engine import (
    ERROR_TYPE,
    IcebergMergeEngine,
    SilverContract,
    SilverContractLoader,
    SilverQualityEngine,
    SilverQuarantineManager,
)

PROFILE = "local_nine"
NAMESPACE = "silver_local"
MAPPINGS = (
    ("faostat_production", "faostat_production", "faostat_production"),
    ("faostat_monthly_price", "faostat_monthly_price", "faostat_monthly_price"),
    ("faostat_supply_utilization", "faostat_supply_utilization", "faostat_supply_utilization"),
    ("faostat_trade", "faostat_trade", "faostat_trade"),
    ("usda_psd", "usda_psd", "usda_rice_psd"),
    ("usda_rice_yearbook", "usda_rice_yearbook", "usda_rice_yearbook"),
    ("worldbank_pinksheet", "worldbank_pinksheet", "worldbank_commodity_monthly"),
    ("thitruongnongsan", "thitruongnongsan", "thitruongnongsan"),
    ("nso", "nso", "nso_rice_statistics"),
)
BRONZE_SOURCES = tuple(m[0] for m in MAPPINGS)
DATASETS = tuple(m[1] for m in MAPPINGS)
AUDIT_COLUMNS = (
    "_ingestion_run_id", "_ingestion_batch_id", "_ingestion_chunk_id",
    "_ingestion_timestamp", "_source_id", "_source_file",
    "_source_checksum", "_source_snapshot_id",
)


def active_profile() -> Optional[str]:
    profile = os.getenv("SILVER_LOCAL_PROFILE")
    enabled = os.getenv("SILVER_LOCAL_ENABLED", "0")
    if profile == PROFILE or enabled == "1":
        return PROFILE
    return None


def require_profile(profile: Optional[str], release: Optional[str] = None) -> None:
    if profile != PROFILE or release:
        raise ValueError("Expected active profile 'local_nine'")


def mapping(dataset: str):
    for source, name, target in MAPPINGS:
        if dataset == name:
            return source, target
    raise ValueError(f"Unknown dataset: {dataset}")


def validate_registry(registry=None):
    from ingestion.config.registry import SourceRegistry

    registry = registry or SourceRegistry()
    registry.load()
    sources = registry.get_all_sources()
    for name in BRONZE_SOURCES:
        cfg = sources.get(name)
        if cfg is None or not cfg.enabled or cfg.source_type.value != "LOCAL_FILE":
            raise ValueError(f"Missing or disabled source in registry: {name}")
    return [sources[name] for name in BRONZE_SOURCES]


def local_contract(loader: SilverContractLoader, dataset: str) -> SilverContract:
    _, target = mapping(dataset)
    original = loader.load_contract(dataset)
    original.validate_executable()
    data = copy.deepcopy(original._data)
    data["dataset"]["silver_output"] = f"iceberg.{NAMESPACE}.{target}"
    contract = SilverContract(data)
    contract.validate_executable()
    return contract


def trigger_spark_job(
    job_file: str = "run_all_silver.py",
    mode: str = "full",
    run_id: Optional[str] = None,
    dataset: str = "all",
    pipeline_run_id: Optional[str] = None,
    action: str = "run",
    watermark=None,
    release=None,
    profile: Optional[str] = PROFILE,
    bronze_snapshot_id=None,
):
    """Gọi HTTP POST sang container Spark (`spark_api_server.py`) để chạy job Silver."""
    url = os.environ.get("SPARK_API_URL", "http://spark-iceberg:5005/run")
    payload = {
        "job": job_file, "mode": mode, "run_id": run_id, "dataset": dataset,
        "pipeline_run_id": pipeline_run_id, "action": action, "watermark": watermark,
        "profile": profile or PROFILE, "bronze_snapshot_id": bronze_snapshot_id,
    }
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"}, method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=3600) as resp:
            result = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"Spark job failed HTTP {exc.code}: {exc.read().decode('utf-8')}") from exc
    if result.get("status") != "SUCCESS" or "result" not in result:
        raise RuntimeError(f"Spark job returned error: {result}")
    return result["result"]


@dataclass(frozen=True)
class BronzeReadContext:
    bronze_input: str
    bronze_read_snapshot_id: Optional[int]


@runtime_checkable
class ReadContextTransformer(Protocol):
    def preprocess_with_read_context(self, df, context: BronzeReadContext):
        ...


class SilverTransformationFramework:
    def __init__(self, spark, contract_dir: Optional[str] = None, release=None, profile: Optional[str] = None):
        self.spark = spark
        self.profile = profile or active_profile()
        self.contract_loader = SilverContractLoader(contract_dir)
        self.quarantine_manager = SilverQuarantineManager(spark)
        self.merge_engine = IcebergMergeEngine(spark)

    def contract(self, dataset_id: str) -> SilverContract:
        if self.profile == PROFILE:
            return local_contract(self.contract_loader, dataset_id)
        contract = self.contract_loader.load_contract(dataset_id)
        contract.validate_executable()
        return contract

    def transformer(self, dataset_id: str):
        module_name = f"silver.transformers.{dataset_id}"
        try:
            module = importlib.import_module(module_name)
        except ModuleNotFoundError as exc:
            if exc.name != module_name:
                raise
            return None
        cls_name = "".join(word.capitalize() for word in dataset_id.split("_")) + "Transformer"
        cls = getattr(module, cls_name)
        if dataset_id in {"faostat_production", "faostat_monthly_price", "faostat_supply_utilization"}:
            return cls(contract_dir=self.contract_loader.contract_dir)
        return cls()

    @staticmethod
    def normalize(df, contract: SilverContract):
        """Chiếu cột và ép kiểu theo schema trong YAML contract, ghi nhận lỗi ép kiểu vào `_sys_cast_errors`."""
        from pyspark.sql import functions as F, types as T

        if "_source_payload" not in df.columns:
            df = df.withColumn(
                "_source_payload",
                F.to_json(F.struct(*[F.col(c) for c in sorted(df.columns)]), options={"ignoreNullFields": "false"}),
            )

        output, errors = [], []
        for col_def in contract.columns:
            name = col_def["name"]
            source = sanitize_column_name(col_def.get("source_column", name))
            dtype = col_def["data_type"]
            if source not in df.columns:
                if not col_def.get("nullable", True):
                    raise ValueError(f"{contract.dataset_name}: missing required Bronze column {source}")
                output.append(F.lit(None).cast(dtype).alias(name))
                continue

            raw = F.trim(F.col(source).cast("string"))
            missing = raw.isNull() | (raw == "")
            if dtype != "string":
                missing = missing | F.upper(raw).isin("NA", "N/A", "NULL", "..", "...", "…")

            if dtype == "string":
                typed = F.col(source).cast("string") if col_def.get("preserve_whitespace") else F.when(~missing, raw)
            else:
                typed = F.when(~missing, F.expr(f"try_cast(`{source}` AS {dtype})"))
                if dtype in {"integer", "int", "long", "bigint"} and isinstance(df.schema[source].dataType, T.NumericType):
                    typed = F.when(F.col(source) == typed.cast(df.schema[source].dataType), typed)
                if dtype in {"double", "float"}:
                    typed = F.when(~F.isnan(typed) & (F.abs(typed) != F.lit(float("inf"))), typed)

            errors.append(
                F.when(
                    ~missing & typed.isNull(),
                    F.struct(
                        F.lit("SYS_CAST_ERR").alias("rule_id"),
                        F.lit(f"Cannot cast {source} to {dtype}").alias("error_message"),
                        F.lit(name).alias("failed_column"),
                    ),
                )
            )
            output.append(typed.alias(name))

        names = {c["name"] for c in contract.columns}
        extras = [c for c in df.columns if c.startswith("_") and c not in names and c != "_sys_cast_errors"]
        return df.select(
            *output,
            *[F.col(c) for c in extras],
            F.filter(F.array(*errors).cast(ERROR_TYPE), lambda x: x.isNotNull()).alias("_sys_cast_errors"),
        )

    def run(
        self,
        dataset_id: str,
        pipeline_run_id: str,
        mode: str = "full",
        run_id: Optional[str] = None,
        watermark=None,
        bronze_snapshot_id: Optional[int] = None,
    ):
        from pyspark import StorageLevel
        from pyspark.sql import functions as F, types as T

        contract = self.contract(dataset_id)
        self.quarantine_manager.target_table = contract.silver_output.rsplit(".", 1)[0] + ".dead_letters"
        cached = []
        try:
            # Bước 1: Đọc dữ liệu từ snapshot của bảng Bronze
            current = self.spark.sql(f"SELECT snapshot_id FROM {contract.bronze_input}.refs WHERE name = 'main'").first()
            read_snapshot_id = current[0] if current else None
            if bronze_snapshot_id is not None and read_snapshot_id != int(bronze_snapshot_id):
                raise ValueError(f"Bronze snapshot drift: {contract.bronze_input}")

            reader = self.spark.read.format("iceberg")
            if read_snapshot_id is not None:
                reader = reader.option("snapshot-id", str(read_snapshot_id))
            bronze = reader.load(contract.bronze_input)
            if mode == "incremental":
                if run_id:
                    bronze = bronze.filter(F.col("_ingestion_run_id") == F.lit(run_id))
                if watermark:
                    bronze = bronze.filter(F.col("_ingestion_timestamp") > F.lit(watermark))

            bronze = bronze.withColumn(
                "_source_payload",
                F.to_json(F.struct(*[F.col(c) for c in sorted(bronze.columns)]), options={"ignoreNullFields": "false"})
                if dataset_id == "nso"
                else F.struct(*[F.col(c) for c in sorted(bronze.columns)]),
            )
            if dataset_id == "usda_psd":
                bronze = bronze.localCheckpoint(eager=True)

            # Bước 2: Biến đổi đặc thù từng nguồn & chuẩn hóa theo schema YAML
            transformer = self.transformer(dataset_id)
            obs_metrics, exclusions = {}, None
            if transformer and hasattr(transformer, "observation_audit"):
                obs_metrics = transformer.observation_audit(bronze)
                exclusions = transformer.excluded_records(bronze)

            if isinstance(transformer, ReadContextTransformer):
                bound = bronze.withColumn("_bronze_read_snapshot_id", F.lit(read_snapshot_id).cast("long"))
                bound._is_full_snapshot = mode == "full"
                prepared = transformer.preprocess_with_read_context(bound, BronzeReadContext(contract.bronze_input, read_snapshot_id))
            else:
                prepared = transformer.preprocess(bronze) if transformer else bronze
            normalized = self.normalize(prepared, contract)

            # Bước 3: Kiểm tra Data Quality (YAML rules + business keys + transformer rules)
            rules = list(contract.data_quality_rules)
            required = set(contract.business_key) | {c["name"] for c in contract.columns if not c.get("nullable", True)}
            for name in sorted(required):
                rules.append({"rule_id": f"SYS_REQUIRED_{name}", "sql_expr": f"`{name}` IS NOT NULL", "failed_column": name, "rule": "Required field is missing"})
            if transformer and hasattr(transformer, "quality_rules"):
                rules.extend(transformer.quality_rules())

            checked = SilverQualityEngine(rules).evaluate(normalized)
            payload_expr = (
                F.col("_source_payload")
                if isinstance(checked.schema["_source_payload"].dataType, T.StringType)
                else F.to_json(F.col("_source_payload"), options={"ignoreNullFields": "false"})
            )
            checked = checked.withColumn("_source_payload", F.when(F.size("dq_errors") > 0, payload_expr)).persist(StorageLevel.MEMORY_AND_DISK)
            cached.append(checked)

            stats = checked.agg(
                F.count("*").alias("prepared_count"),
                F.sum(F.when(F.size("dq_errors") > 0, 1).otherwise(0)).alias("quarantine_count"),
                F.sum(F.when(F.size("_dq_warnings") > 0, 1).otherwise(0)).alias("warning_count"),
            ).first().asDict()
            prepared_count = stats["prepared_count"]
            quarantine_count = stats["quarantine_count"] or 0
            valid_count = prepared_count - quarantine_count

            # Bước 4: Cách ly các bản ghi lỗi sang bảng dead_letters
            self.quarantine_manager.ensure_table()
            if exclusions is not None and obs_metrics.get("excluded_record_count", 0) > 0:
                self.quarantine_manager.route_quarantine(exclusions, f"{dataset_id}_exclusions", pipeline_run_id, ["source_table"])
            if quarantine_count > 0:
                self.quarantine_manager.route_quarantine(checked.filter(F.size("dq_errors") > 0), dataset_id, pipeline_run_id, contract.business_key)

            valid = checked.filter(F.size("dq_errors") == 0).select(
                *[c["name"] for c in contract.columns],
                *[c for c in AUDIT_COLUMNS if c in checked.columns],
                "_dq_warnings",
            )

            # Bước 5: Khử trùng lặp theo business_key & MERGE vào bảng Silver
            dedup = self.merge_engine.deduplicate(valid, contract.business_key)
            if dedup is valid:
                dedup_count = valid_count
            else:
                dedup = dedup.persist(StorageLevel.MEMORY_AND_DISK)
                cached.append(dedup)
                dedup_count = dedup.count()

            output = dedup.withColumn("_silver_processed_at", F.lit(datetime.now(timezone.utc)))
            self.merge_engine.merge(output, contract.silver_output, contract.business_key, contract.partition_columns)

            result = {
                "status": "SUCCESS",
                "dataset": dataset_id,
                "pipeline_run_id": pipeline_run_id,
                "target_table": contract.silver_output,
                "bronze_read_snapshot_id": read_snapshot_id,
                "prepared_count": prepared_count,
                "valid_count": valid_count,
                "quarantine_count": quarantine_count,
                "warning_count": stats["warning_count"] or 0,
                "dedup_count": dedup_count,
                "duplicate_count": valid_count - dedup_count,
            }
            result.update(obs_metrics)
            return result
        finally:
            for df in reversed(cached):
                try:
                    df.unpersist()
                except Exception:
                    pass


def check_bronze(spark, contracts, profile=None):
    results = {}
    for contract in contracts:
        contract.validate_executable()
        if spark.table(contract.bronze_input).limit(1).count() == 0:
            raise ValueError(f"Bronze readiness failed: {contract.bronze_input} is empty")
        results[contract.source_id] = {"ready": True, "table": contract.bronze_input}
    return {"status": "PASSED", "tables": results}


def audit_tables(spark, contracts):
    from pyspark.sql import functions as F

    results = {}
    for contract in contracts:
        contract.validate_executable()
        df = spark.table(contract.silver_output)
        bk_cols = [F.col(f"`{k}`") for k in contract.business_key]
        dup_exists = df.groupBy(*bk_cols).count().where("count > 1").limit(1).count()
        if dup_exists:
            raise ValueError(f"Duplicate business keys in {contract.silver_output}")
        results[contract.silver_output] = {"rows": df.count(), "status": "PASSED"}
    return {"status": "PASSED", "tables": results}
