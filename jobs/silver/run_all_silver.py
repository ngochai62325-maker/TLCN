#!/usr/bin/env python3
"""CLI chạy tầng Silver (chuyển đổi 9 bảng Bronze -> Silver Iceberg, kiểm tra readiness & audit)."""

import argparse
from contextlib import nullcontext
from datetime import datetime
import json
import logging
import os
from pathlib import Path
import sys
import uuid

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from silver.engine import SilverContractLoader, get_spark_session
from silver.framework import (
    DATASETS,
    SilverTransformationFramework,
    audit_tables,
    check_bronze,
    mapping,
)

ALIASES = {"usda_export_price": "usda_rice_yearbook"}


def datasets(contract_dir):
    loader = SilverContractLoader(str(contract_dir))
    return {p.stem: loader.load_contract(p.stem) for p in sorted(Path(contract_dir).glob("*.yaml"))}


def selected_sources(dataset, contracts, release=None, profile=None, contract_dir=None):
    if dataset == "all":
        return [k for k in DATASETS if k in contracts]
    targets = [ALIASES.get(k.strip(), k.strip()) for k in dataset.split(",")]
    if len(targets) != len(set(targets)) or any(k not in contracts for k in targets):
        raise ValueError(f"Unknown or duplicate dataset in '{dataset}'")
    return targets


def table_identity(spark, name):
    if not spark.catalog.tableExists(name):
        return {"exists": False}
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    metadata = table.operations().current()
    current = metadata.currentSnapshot()
    return {
        "exists": True,
        "uuid": str(metadata.uuid()),
        "location": str(metadata.location()),
        "schema_id": metadata.currentSchemaId(),
        "metadata_location": str(metadata.metadataFileLocation()),
        "snapshot_id": str(current.snapshotId()) if current else None,
    }


def _source_lock(target: str):
    if not os.environ.get("INGESTION_DB_URL"):
        return nullcontext()
    from ingestion.storage.metadata_repository import MetadataRepository

    source_id = mapping(target)[0] if target in DATASETS else target
    return MetadataRepository().source_lock(source_id)


def run_pipeline(
    dataset="all",
    mode="full",
    run_id=None,
    watermark=None,
    pipeline_run_id=None,
    contract_dir=None,
    spark=None,
    release=None,
    profile=None,
    bronze_snapshot_id=None,
):
    contract_dir = Path(contract_dir or ROOT / "contracts/silver")
    contracts = datasets(contract_dir)
    targets = selected_sources(dataset, contracts, release, profile, contract_dir)
    session = spark or get_spark_session("RiceLakehouseSilver")
    framework = SilverTransformationFramework(session, str(contract_dir), profile=profile)
    pipeline_run_id = pipeline_run_id or str(uuid.uuid4())
    results = {}
    try:
        for target in targets:
            with _source_lock(target):
                res = framework.run(
                    target,
                    pipeline_run_id,
                    mode=mode,
                    run_id=run_id,
                    watermark=watermark,
                    bronze_snapshot_id=bronze_snapshot_id,
                )
                table = framework.contract(target).silver_output
                res["commit_verified"] = {**table_identity(session, table), "rows": session.table(table).count()}
                results[target] = res
        return results
    finally:
        if spark is None:
            session.stop()


def main(default_dataset="all"):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", "--source", dest="dataset", default=default_dataset)
    parser.add_argument("--mode", choices=["full", "incremental"], default="full")
    parser.add_argument("--run-id")
    parser.add_argument("--watermark", type=datetime.fromisoformat)
    parser.add_argument("--pipeline-run-id", default=None)
    parser.add_argument("--contract-dir", default=str(ROOT / "contracts/silver"))
    parser.add_argument("--output-json", type=Path)
    parser.add_argument("--check-bronze", action="store_true")
    parser.add_argument("--audit", action="store_true")
    parser.add_argument("--profile", default=None)
    parser.add_argument("--bronze-snapshot-id", type=int)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")

    if args.audit or args.check_bronze:
        session = get_spark_session("SilverAudit")
        try:
            contracts = datasets(args.contract_dir)
            framework = SilverTransformationFramework(session, args.contract_dir, profile=args.profile)
            selected = [framework.contract(k) for k in selected_sources(args.dataset, contracts)]
            result = check_bronze(session, selected) if args.check_bronze else audit_tables(session, selected)
        finally:
            session.stop()
    else:
        result = run_pipeline(
            dataset=args.dataset,
            mode=args.mode,
            run_id=args.run_id,
            watermark=args.watermark,
            pipeline_run_id=args.pipeline_run_id,
            contract_dir=args.contract_dir,
            profile=args.profile,
            bronze_snapshot_id=args.bronze_snapshot_id,
        )

    encoded = json.dumps(result, ensure_ascii=False, default=str, indent=2)
    print("SILVER_RESULT=" + json.dumps(result, default=str))
    if args.output_json:
        args.output_json.write_text(encoded + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
