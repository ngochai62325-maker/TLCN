"""Transformer chuẩn hóa 13 bảng NSO/GSO (`V06.12.csv` .. `V06.24.csv`) về chuẩn đơn vị quốc gia."""

from __future__ import annotations

from collections import defaultdict
from decimal import Decimal, localcontext
from functools import reduce
import hashlib
import json
from pathlib import Path

try:
    from pyspark.sql import functions as F, types as T
except ImportError:  # Cho phép import các hàm ngữ nghĩa trên Windows host chưa cài PySpark
    F = T = None

from silver.framework import AUDIT_COLUMNS, BronzeReadContext
from silver.transformers.faostat_source import sql_rule

INVENTORY_PATH = Path(__file__).resolve().parents[3] / "config/silver/nso_v2_metadata.json"

NATIONAL_MEASURES = {
    "t_ng_di_n_t_ch_ngh_n_ha_": ("area", "annual"),
    "di_n_t_ch_l_a_ng_xu_n_ngh_n_ha_": ("area", "winter_spring"),
    "di_n_t_ch_l_a_h_thu_ngh_n_ha_": ("area", "summer_autumn"),
    "di_n_t_ch_l_a_m_a_ngh_n_ha_": ("area", "main_season"),
    "t_ng_s_n_lu_ng_ngh_n_t_n_": ("production", "annual"),
    "s_n_lu_ng_l_a_ng_xu_n_ngh_n_t_n_": ("production", "winter_spring"),
    "s_n_lu_ng_l_a_h_thu_ngh_n_t_n_": ("production", "summer_autumn"),
    "s_n_lu_ng_l_a_m_a_ngh_n_t_n_": ("production", "main_season"),
}


def normalize_source_column(table, col, metadata=None):
    tables = (metadata or json.loads(INVENTORY_PATH.read_text(encoding="utf-8"))).get("tables", {})
    spec = tables.get(table, {})
    labels = spec.get("source_column_labels", {})
    if col in labels:
        return labels[col]
    base = spec.get("source_column_label")
    if not base or " (" not in base:
        return base or col
    prefix, unit_part = base.rsplit(" (", 1)
    if col.startswith("so_b_"):
        return f"{prefix} — Sơ bộ {col[-4:]} ({unit_part}"
    if col.startswith("col_") and col[4:].isdigit():
        return f"{prefix} — Năm {col[4:]} ({unit_part}"
    return base


def source_geography_key(raw):
    return "__national_table_scope__" if raw is None else "raw:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()


def discrepancy_evidence(rows, policy):
    """Đối soát chéo số liệu giữa V06.12 (toàn quốc) và V06.13–V06.24 (tỉnh/thành) để gắn cờ cảnh báo."""
    keys = NsoTransformer.business_keys
    values = {tuple(r[k] for k in keys): r["value_source"] for r in rows}
    warnings = defaultdict(list)
    half = Decimal(policy["native_rounding_half_step"])

    def warn(rule, members, detail):
        event = {
            "rule_id": rule,
            "policy_version": policy["version"],
            "detail": detail,
            "members": [{"key": list(k), "value_source": str(values[k])} for k in members],
        }
        for key in members:
            warnings[key].append(event)

    with localcontext() as ctx:
        ctx.prec = 50
        national = source_geography_key(None)
        country = source_geography_key("C? NU?C")
        for key, value in sorted(values.items()):
            table, geo, year, measure, season, kind = key
            if table == "V06.12.csv" and season == "annual":
                peer = ("V06.13.csv" if measure == "area" else "V06.15.csv", country, year, measure, season, kind)
                if peer in values and value != values[peer]:
                    warn("NSO_CROSS_TABLE", [key, peer], {"difference_source_scale": str(value - values[peer]), "tolerance": "0"})
                seasonal = [(table, national, year, measure, s, kind) for s in ("winter_spring", "summer_autumn", "main_season")]
                if all(k in values for k in seasonal):
                    delta = value - sum((values[k] for k in seasonal), Decimal(0))
                    bound = half * (1 + len(seasonal))
                    if abs(delta) > bound:
                        warn("NSO_SEASON_TOTAL", [key, *seasonal], {"difference_source_scale": str(delta), "envelope": str(bound)})
            if measure == "yield" and table != "V06.12.csv":
                number = int(table[4:6])
                area = (f"V06.{number-1}.csv", geo, year, "area", season, kind)
                production = (f"V06.{number+1}.csv", geo, year, "production", season, kind)
                if area in values and production in values and values[area] > half:
                    low = 10 * max(Decimal(0), values[production] - half) / (values[area] + half)
                    high = 10 * (values[production] + half) / (values[area] - half)
                    if high < value - half or low > value + half:
                        warn(
                            "NSO_AREA_YIELD_PRODUCTION",
                            [area, key, production],
                            {"implied_yield_interval": [str(low), str(high)], "reported_yield_half_step": str(half)},
                        )
    return dict(warnings)


class NsoTransformer:
    dataset_id = "nso"
    business_keys = ["source_table", "source_geography_key", "year", "measure", "season", "statistic_kind"]

    def __init__(self):
        self.metadata = json.loads(INVENTORY_PATH.read_text(encoding="utf-8"))
        self.inventory = self.metadata["tables"]
        for spec in self.inventory.values():
            if not spec.get("unit_reference") or not spec.get("unit_evidence"):
                raise ValueError("NSO metadata missing unit_reference or unit_evidence")

    def normalize_source_column(self, table, col):
        return normalize_source_column(table, col, self.metadata)

    def _records(self, df):
        missing = set(AUDIT_COLUMNS) - set(df.columns)
        if missing:
            raise ValueError(f"NSO missing lineage columns: {sorted(missing)}")
        records = df.withColumn("source_table", F.regexp_extract("_source_file", r"(?:^|[/\\])(V06\.[0-9]+\.csv)$", 1))
        files = sorted({r[0] for r in records.select("source_table").distinct().limit(len(self.inventory) + 1).collect()})
        if files and (set(files) - set(self.inventory)):
            raise ValueError(f"Unprofiled NSO files: {sorted(set(files) - set(self.inventory))}")

        layouts = {}
        for f in files:
            spec = self.inventory[f]
            miss_cols = set(spec["source_columns"]) - set(df.columns)
            if miss_cols:
                raise ValueError(f"NSO {f} missing source columns: {sorted(miss_cols)}")
            layouts.setdefault(tuple(spec["source_columns"]), []).append(f)

        structural, width = F.lit(False), F.lit(0)
        for fields, group in layouts.items():
            selected = F.col("source_table").isin(group)
            blank = lambda c: F.coalesce(F.trim(F.col(c).cast("string")), F.lit("")) == ""
            empty = reduce(lambda a, b: a & b, [blank(c) for c in fields])
            nul_footer = (F.col(fields[0]) == "\x00") & reduce(lambda a, b: a & b, [blank(c) for c in fields[1:]])
            structural = structural | (selected & (empty | F.coalesce(nul_footer, F.lit(False))))
            width = F.when(selected, len(NATIONAL_MEASURES) if group == ["V06.12.csv"] else len(fields) - 1).otherwise(width)

        if "_source_payload" not in records.columns:
            records = records.withColumn("_source_payload", F.to_json(F.struct(*[F.col(c) for c in df.columns]), {"ignoreNullFields": "false"}))
        return records.withColumn("_structural", structural).withColumn("_width", width), files

    def observation_audit(self, df):
        records, _ = self._records(df)
        stats = records.agg(
            F.sum("_width").alias("observation_count"),
            F.sum(F.when(F.col("_structural"), F.col("_width")).otherwise(0)).alias("excluded_count"),
            F.sum(F.col("_structural").cast("long")).alias("excluded_record_count"),
        ).first()
        return {k: v or 0 for k, v in stats.asDict().items()}

    def excluded_records(self, df):
        records, _ = self._records(df)
        return records.filter("_structural").withColumn(
            "dq_errors",
            F.array(F.struct(F.lit("NSO_V2_STRUCTURAL").alias("rule_id"), F.lit("Blank or NUL footer record").alias("error_message"), F.lit("source_record").alias("failed_column"))),
        )

    def preprocess(self, df):
        bound = df if "_bronze_read_snapshot_id" in df.columns else df.withColumn("_bronze_read_snapshot_id", F.lit(0).cast("long"))
        return self.preprocess_with_read_context(bound, BronzeReadContext("iceberg.bronze.nso", 0))

    def preprocess_with_read_context(self, df, context: BronzeReadContext):
        out = self._preprocess(df)
        if not getattr(df, "_is_full_snapshot", False) and isinstance(context.bronze_read_snapshot_id, int) and context.bronze_read_snapshot_id > 0:
            full = df.sparkSession.read.format("iceberg").option("snapshot-id", str(context.bronze_read_snapshot_id)).load(context.bronze_input)
            diag_source = self._preprocess(full)
        else:
            diag_source = out
        diag_rows = (
            diag_source.filter("statistic_kind = 'quantity' AND _numeric_valid AND year IS NOT NULL AND value_source IS NOT NULL")
            .select(*self.business_keys, "value_source")
            .distinct()
            .collect()
        )
        evidence = discrepancy_evidence([r.asDict() for r in diag_rows], self.metadata["diagnostic_policy"])
        schema = T.StructType([out.schema[k] for k in self.business_keys] + [T.StructField("diagnostic_evidence", T.StringType())])
        diag_df = df.sparkSession.createDataFrame(
            [tuple(key) + (json.dumps(events, ensure_ascii=False, sort_keys=True),) for key, events in sorted(evidence.items())],
            schema,
        )
        out = out.join(F.broadcast(diag_df), self.business_keys, "left").fillna({"diagnostic_evidence": "[]"})
        return out.withColumn("bronze_read_snapshot_id", F.col("_bronze_read_snapshot_id")).drop("_bronze_read_snapshot_id")

    def _preprocess(self, df):
        records, files = self._records(df)
        if not files:
            files = ["V06.12.csv"]
            for c in self.inventory[files[0]]["source_columns"]:
                if c not in records.columns:
                    records = records.withColumn(c, F.lit(None).cast("string"))
        records = records.filter("NOT _structural")
        audit = [c for c in records.columns if c.startswith("_") and c not in {"_structural", "_width"}]

        groups = {}
        for f in files:
            groups.setdefault(tuple(self.inventory[f]["source_columns"]), []).append(f)

        pieces = []
        for group in groups.values():
            spec = self.inventory[group[0]]
            national = group == ["V06.12.csv"]
            columns = NATIONAL_MEASURES if national else spec["measure_columns"]
            meta_kv = []
            if not national:
                for f in group:
                    meta_kv.extend([F.lit(f), F.struct(F.lit(self.inventory[f]["measure"]).alias("measure"), F.lit(self.inventory[f]["season"]).alias("season"), F.lit(self.inventory[f]["source_column_label"]).alias("label"))])
            mapped = F.element_at(F.create_map(*meta_kv), F.col("source_table")) if meta_kv else None

            entries = []
            for c in columns:
                measure, season = (tuple(F.lit(v) for v in NATIONAL_MEASURES[c]) if national else (mapped["measure"], mapped["season"]))
                period = F.col("nam") if national else F.lit(("So b? " if c.startswith("so_b_") else "") + c[-4:])
                if national:
                    src_col = F.lit(self.normalize_source_column("V06.12.csv", c))
                elif c.startswith("so_b_") or (c.startswith("col_") and c[4:].isdigit()):
                    tag = f" — {'Sơ bộ' if c.startswith('so_b_') else 'Năm'} {c[-4:]} ("
                    src_col = F.concat(F.substring_index(mapped["label"], " (", 1), F.lit(tag), F.substring_index(mapped["label"], " (", -1))
                else:
                    src_col = mapped["label"]
                entries.append(F.struct(src_col.alias("source_column"), F.col(c).cast("string").alias("value_raw"), period.alias("period_raw"), measure.alias("measure"), season.alias("season")))

            piece = records.filter(F.col("source_table").isin(group)).withColumn("o", F.explode(F.array(*entries)))
            pieces.append(
                piece.select(
                    *audit, "source_table", "o.*",
                    (F.lit(None).cast("string") if national else F.col("t_nh_th_nh_ph_")).alias("geography_raw"),
                    (F.col("gi_tr_v_ch_s_ph_t_tri_n") if national else F.lit(None).cast("string")).alias("_statistic_raw"),
                )
            )

        out = reduce(lambda a, b: a.unionByName(b), pieces)
        national = F.col("source_table") == "V06.12.csv"
        kind = F.when(~national | (F.col("_statistic_raw") == "Giá tr?"), "quantity").when(
            F.col("_statistic_raw") == "Ch? s? phát tri?n (Nam tru?c =100) - %", "development_index"
        )
        raw = F.trim(F.col("value_raw"))
        missing = F.when(raw.isNull(), "source_null").when(raw == "", "source_blank").when(raw == "..", "source_marker_unspecified")
        out = (
            out.withColumn("statistic_kind", kind)
            .withColumn("missing_reason", missing)
            .withColumn("value_source", F.when(F.col("missing_reason").isNull(), F.expr("try_cast(trim(value_raw) AS decimal(28,8))")))
            .withColumn(
                "_numeric_valid",
                F.col("missing_reason").isNotNull()
                | (
                    raw.rlike(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$")
                    & F.col("value_source").isNotNull()
                    & ~raw.rlike(r"^-.*[1-9]")
                    & ~raw.rlike(r"\.\d{8}\d*[1-9]\d*$")
                ),
            )
            .withColumn(
                "source_geography_key",
                F.when(national, "__national_table_scope__").otherwise(
                    F.when(F.length(F.trim("geography_raw")) > 0, F.concat(F.lit("raw:"), F.sha2(F.encode("geography_raw", "UTF-8"), 256)))
                ),
            )
        )

        cand_map = F.create_map(*[
            x for lbl, (name, lvl) in self.metadata["geography_candidates"].items()
            for x in (F.lit(lbl), F.struct(F.lit(name).alias("name"), F.lit(lvl).alias("level")))
        ])
        cand = F.element_at(cand_map, F.col("geography_raw"))
        out = (
            out.withColumn("geography_name_candidate", cand["name"])
            .withColumn("geography_level", F.when(national, "national").otherwise(F.coalesce(cand["level"], F.lit("unknown"))))
            .withColumn("geography_status", F.when(national, "national_scope_metadata").when(cand.isNotNull(), "candidate_review").otherwise("unmapped_review"))
            .withColumn("geography_code", F.lit(None).cast("string"))
            .withColumn("boundary_version", F.lit(None).cast("string"))
            .withColumn("geography_mapping_version", F.lit(self.metadata["geography_mapping_version"]))
            .withColumn(
                "geography_evidence",
                F.when(
                    national,
                    F.lit(json.dumps(self.metadata["national_scope_evidence"], ensure_ascii=False, sort_keys=True)),
                ).otherwise(F.lit("Candidate labels only; no approved historical code, boundary or hierarchy")),
            )
            .withColumn("year", F.when(F.col("period_raw").rlike(r"^(?:So b\? )?[1-9]\d{3}$"), F.expr("try_cast(right(period_raw, 4) AS int)")))
            .withColumn("release_status", F.when(F.col("period_raw").startswith("So b? "), "provisional").otherwise("unconfirmed"))
        )

        unit_map = F.create_map(*[
            x for name, spec in self.metadata["units"].items()
            for x in (F.lit(name), F.struct(F.lit(spec["unit"]).alias("unit"), F.lit(spec["factor"]).cast("decimal(8,0)").alias("factor"), F.lit(spec["source_unit_reference"]).alias("source_unit")))
        ])
        idx = F.col("statistic_kind") == "development_index"
        u_map = F.element_at(unit_map, F.when(idx, "development_index").otherwise(F.col("measure")))
        headers = dict(zip(self.inventory["V06.12.csv"]["source_columns"], self.inventory["V06.12.csv"]["raw_headers"]))
        hdr_units = F.create_map(*[
            x for name in NATIONAL_MEASURES
            for x in (F.lit(self.normalize_source_column("V06.12.csv", name)), F.lit(headers[name].rsplit("(", 1)[1].rstrip(")")))
        ])

        out = (
            out.withColumn("unit_raw", F.when(national, F.when(idx, "%").otherwise(F.element_at(hdr_units, F.col("source_column")))))
            .withColumn("unit", u_map["unit"])
            .withColumn("conversion_factor", u_map["factor"])
            .withColumn("unit_source_reference", u_map["source_unit"])
            .withColumn("value", F.expr("try_cast(value_source * conversion_factor AS decimal(28,8))"))
        )
        for field in ("unit_reference", "unit_evidence"):
            lkp = F.create_map(*[
                x for f, sp in self.inventory.items()
                for x in (F.lit(f), F.lit(json.dumps(sp[field], ensure_ascii=False, sort_keys=True) if field == "unit_evidence" else sp[field]))
            ])
            out = out.withColumn(field, F.element_at(lkp, F.col("source_table")))

        return (
            out.withColumn("unit_status", F.when(national, "source_header").otherwise("owner_approved_reference"))
            .withColumn("unit_mapping_version", F.lit(self.metadata["unit_mapping_version"]))
            .withColumn("metadata_version", F.lit(self.metadata["metadata_version"]))
            .withColumn("quality_status", F.when(F.col("missing_reason").isNotNull(), "MISSING").otherwise("NORMALIZED"))
            .withColumn("review_reason", F.when(~national, F.lit("historical_geography_unmapped")))
        )

    @staticmethod
    def quality_rules():
        rules = [sql_rule("NSO_V2_NUMERIC", "_numeric_valid", "value_raw", "Invalid/negative/overflowing numeric source")]
        rules.extend(
            sql_rule(f"NSO_V2_LINEAGE_{c}", f"`{c}` IS NOT NULL AND length(trim(cast(`{c}` AS STRING))) > 0", c, "Bronze lineage required")
            for c in AUDIT_COLUMNS if c != "_source_snapshot_id"
        )
        return rules


NsoVietnamV2Transformer = NsoTransformer
