"""API-KPI.1 foundation. Writes only to an explicitly owned sandbox ref.
No main merge, staging scan, archive or Gold computation. Production enablement
and document/API source ownership require a separately reviewed integration.
"""
import os
import re
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from api_dataset_registry import get_dataset_config
from env_config import S3_BUCKET_NAME
from generic_silver_quality import split_dq as generic_split_dq
from generic_silver_conflict import split_equal_timestamp_conflicts as generic_conflicts
from generic_silver_dedup import deterministic_deduplicate as generic_dedup
from generic_silver_classifier import classify_against_target as generic_classify
from generic_silver_merge import merge_into_silver as generic_merge
from generic_silver_quarantine import write_quarantine_rows

CONFIG = get_dataset_config("kpi.cusc")
BUSINESS_KEY = CONFIG.business_key
UPDATED = "thoi_gian_cap_nhat_nguon"
METADATA = ("_source_system", "_source_type", "_dataset", "_schema_version", "_ingestion_mode",
            "_batch_id", "_source_updated_at", "_ingested_at", "_record_checksum")
COLUMNS = (*CONFIG.canonical_fields, *METADATA)


def build_silver_input_schema():
    return StructType([StructField(f.name, f.dataType, True) for f in CONFIG.spark_source_schema.fields] +
        [StructField(name, TimestampType() if name in ("_source_updated_at", "_ingested_at") else StringType(), True) for name in METADATA])


def canonical_schema():
    return StructType([StructField(CONFIG.canonical_field(f.name), f.dataType, True) for f in CONFIG.spark_source_schema.fields] +
        build_silver_input_schema().fields[len(CONFIG.source_fields):])


def bronze_batch_path(batch_id):
    if not isinstance(batch_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", batch_id):
        raise ValueError("Invalid KPI Bronze batch identity")
    return f"s3a://{S3_BUCKET_NAME}/{CONFIG.bronze_prefix.strip('/')}/batch_id={batch_id}/data.parquet"


def map_source_to_canonical(df):
    if not set(CONFIG.source_fields + METADATA).issubset(df.columns):
        raise ValueError("KPI Bronze fields/metadata missing")
    return df.select(*[F.col(k).alias(v) for k,v in CONFIG.source_to_canonical.items()], *METADATA)


DQ_RULES = (
    ("MISSING_RECORD_ID", "ma_ban_ghi is null or trim(ma_ban_ghi) = ''"),
    ("MISSING_INDICATOR", "ma_chi_tieu is null or trim(ma_chi_tieu) = ''"),
    ("INVALID_UNIT", "nhom_don_vi is null or trim(nhom_don_vi) = '' or split(ma_chi_tieu, '-')[0] <> nhom_don_vi"),
    ("INVALID_QUARTER", "quy_danh_gia is null or not (quy_danh_gia rlike '^Q[1-4]/[0-9]{4}$')"),
    ("INVALID_STATUS", "ket_qua_he_thong is null or ket_qua_he_thong not in ('CHƯA ĐẾN KỲ ĐÁNH GIÁ','KHÔNG ĐẠT','ĐẠT')"),
    ("MISSING_DESCRIPTION", "noi_dung_muc_tieu is null or trim(noi_dung_muc_tieu) = ''"),
    ("MISSING_UPDATED_AT", "thoi_gian_cap_nhat_nguon is null"),
    ("UNSUPPORTED_DELETE", "da_xoa is null or da_xoa <> false"),
    ("INVALID_SOURCE_IDENTITY", "_dataset is null or _dataset <> 'kpi.cusc' or _schema_version is null or _schema_version <> '1.0-demo' or _source_system is null or _source_system <> 'ctu_ioc' or _source_type is null or upper(_source_type) <> 'API'"),
    ("MISSING_LINEAGE", "_batch_id is null or trim(_batch_id) = '' or _record_checksum is null or trim(_record_checksum) = '' or _source_updated_at is null or _ingested_at is null"),
    ("UPDATED_AT_MISMATCH", "not (thoi_gian_cap_nhat_nguon <=> _source_updated_at)"),
    ("NONFINITE_MUC_DAT_NUMERIC", "muc_dat_numeric is not null and (isnan(muc_dat_numeric) or abs(muc_dat_numeric) = cast('Infinity' as double))"),
    ("NONFINITE_MUC_DANG_KY_NUMERIC", "muc_dang_ky_numeric is not null and (isnan(muc_dang_ky_numeric) or abs(muc_dang_ky_numeric) = cast('Infinity' as double))"),
)


def split_dq(df):
    return generic_split_dq(df, DQ_RULES)


def split_equal_timestamp_conflicts(df):
    return generic_conflicts(df, business_key=BUSINESS_KEY, source_updated_field=UPDATED, checksum_field="_record_checksum")


def deterministic_deduplicate(df):
    return generic_dedup(df, business_key=BUSINESS_KEY, source_updated_field=UPDATED,
        ingested_at_field="_ingested_at", batch_id_field="_batch_id", checksum_field="_record_checksum", record_id_field="ma_ban_ghi")


def classify_against_target(spark, df):
    return generic_classify(spark, df, target_table=CONFIG.silver_table, business_key=BUSINESS_KEY,
        source_updated_field=UPDATED, checksum_field="_record_checksum", delete_field=None, source_columns=COLUMNS)


def merge_into_silver(spark, df):
    return generic_merge(spark, df, target_table=CONFIG.silver_table, business_key=BUSINESS_KEY,
        source_columns=COLUMNS, source_updated_field=UPDATED, delete_field=None, source_view="kpi_api_merge_source")


def require_sandbox(merge_to_main=False):
    if merge_to_main:
        from kpi_api_scope import require_api_scope
        scope = require_api_scope()
        if scope.get("mode") == "api_main":
            from kpi_api_scope import inspect_api_silver
            inspect_api_silver()
        return scope["target_ref"]
    ref = os.environ.get("API_KPI_SANDBOX_REF", "")
    if not re.fullmatch(r"dbt_gold_test_kpi_api_[0-9a-f]{10}", ref):
        raise ValueError("API-KPI.1 permits an explicit sandbox ref only; no main publication")
    return ref


def init_tables(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    fields = ', '.join('`'+f.name+'` '+f.dataType.simpleString() for f in canonical_schema())
    for table, extra in ((CONFIG.silver_table, "_silver_updated_at timestamp"),
                         (CONFIG.quarantine_table, "_business_key string, rejection_reason string, rejected_at timestamp")):
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({fields}, {extra}) USING iceberg "
                  "TBLPROPERTIES ('gc.enabled'='false', 'write.metadata.delete-after-commit.enabled'='false')")
        expected = set(COLUMNS) | ({"_silver_updated_at"} if table == CONFIG.silver_table else
                                  {"_business_key", "rejection_reason", "rejected_at"})
        if set(spark.table(table).columns) != expected:
            raise RuntimeError("Existing table has incompatible API schema; no document table migration is automatic")


def process_kpi_batch(spark, batch_id, merge_to_main=False):
    ref = require_sandbox(merge_to_main)
    path = bronze_batch_path(batch_id)
    spark.sql("USE REFERENCE " + ref + " IN lakehouse")
    init_tables(spark)
    bronze = map_source_to_canonical(spark.read.schema(build_silver_input_schema()).parquet(path)).localCheckpoint(eager=True)
    if bronze.filter(F.col("_batch_id").isNull() | (F.col("_batch_id") != batch_id)).count():
        raise RuntimeError("Bronze batch metadata differs from requested batch")
    if bronze.count() == 0:
        raise RuntimeError("Empty committed KPI batch")
    valid, invalid = split_dq(bronze)
    clean, conflicts = split_equal_timestamp_conflicts(valid)
    dedup = deterministic_deduplicate(clean).localCheckpoint(eager=True)
    mergeable, target_rejected, stale, duplicate = classify_against_target(spark, dedup)
    rejected = invalid.unionByName(conflicts, allowMissingColumns=True).unionByName(target_rejected, allowMissingColumns=True).localCheckpoint(eager=True)
    mergeable = mergeable.localCheckpoint(eager=True)
    # Same indicator must retain a single non-null description across periods.
    combined = spark.table(CONFIG.silver_table).select("ma_chi_tieu", "nhom_don_vi", "noi_dung_muc_tieu").unionByName(
        mergeable.select("ma_chi_tieu", "nhom_don_vi", "noi_dung_muc_tieu"))
    if combined.groupBy("ma_chi_tieu", "nhom_don_vi").agg(F.countDistinct("noi_dung_muc_tieu").alias("n")).filter("n > 1").count():
        raise RuntimeError("Ambiguous KPI description across periods; no automatic dimension rewrite")
    quarantined = write_quarantine_rows(rejected, target_table=CONFIG.quarantine_table, business_key=BUSINESS_KEY,
        output_columns=[*COLUMNS, "_business_key", "rejection_reason", "rejected_at"])
    merged = merge_into_silver(spark, mergeable)
    if spark.table(CONFIG.silver_table).groupBy(*BUSINESS_KEY).count().filter("count > 1").count():
        raise RuntimeError("Duplicate KPI Silver business keys")
    return dict(batch_id=batch_id, branch_name=ref, merged_to_main=merge_to_main, bronze_count=bronze.count(),
                merge_input_count=merged, quarantined_count=quarantined,
                stale_count=stale.count(), duplicate_count=duplicate.count())
