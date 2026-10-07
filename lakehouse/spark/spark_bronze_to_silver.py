# -*- coding: utf-8 -*-
"""
spark_bronze_to_silver.py (Có Nessie Catalog Versioning)
------------------------------------------------------------
TẦNG SILVER - GHI ĐẦY ĐỦ CỘT NGHIỆP VỤ VÀO APACHE ICEBERG
"""

import os
import sys
from datetime import datetime
import boto3
import argparse
from db_utils import update_pipeline_error
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import current_timestamp, row_number, desc

from nessie_catalog_utils import (
    make_branch_name,
    create_branch,
    use_branch,
    use_main,
    merge_branch_to_main,
    check_quality_silver,
    DataQualityError,
    delete_nessie_orphaned_key,
)
from openmetadata_lineage_utils import get_client, ensure_bronze_table, push_lineage_safe
from env_config import (
    MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, MINIO_BUCKET_NAME,
    NESSIE_API_URL, HADOOP_HOME, SPARK_LOCAL_IP,
)

os.environ["HADOOP_HOME"]           = HADOOP_HOME
os.environ["PATH"]                  = os.path.join(HADOOP_HOME, "bin") + ";" + os.environ.get("PATH", "")
os.environ["AWS_ACCESS_KEY_ID"]     = MINIO_ACCESS_KEY
os.environ["AWS_SECRET_ACCESS_KEY"] = MINIO_SECRET_KEY
os.environ["SPARK_LOCAL_IP"]        = SPARK_LOCAL_IP
os.environ["PYSPARK_SUBMIT_ARGS"] = (
    "--driver-java-options \"-Djava.net.preferIPv4Stack=true\" "
    "--packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,"
    "org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,"
    "org.apache.hadoop:hadoop-aws:3.3.4 "
    "pyspark-shell"
)

SILVER_TABLE = "lakehouse.silver.kpi_cusc_master"
BRONZE_PREFIX          = "bronze/"
BRONZE_ARCHIVE_PREFIX  = "bronze_archive/"
BRONZE_DISCARDED_PREFIX = "bronze_discarded_duplicates/"


def get_spark_session():
    return SparkSession.builder \
        .appName("Bronze_To_Silver_Full_Schema") \
        .config("spark.driver.host", SPARK_LOCAL_IP) \
        .config("spark.driver.bindAddress", SPARK_LOCAL_IP) \
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
                "org.projectnessie.spark.extensions.NessieSparkSessionExtensions") \
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.lakehouse.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog") \
        .config("spark.sql.catalog.lakehouse.uri", NESSIE_API_URL) \
        .config("spark.sql.catalog.lakehouse.ref", "main") \
        .config("spark.sql.catalog.lakehouse.warehouse", "s3a://university-lakehouse/iceberg-warehouse") \
        .config("spark.sql.catalog.lakehouse.cache-enabled", "false") \
        .config("spark.sql.catalogImplementation", "in-memory") \
        .config("spark.sql.catalog.lakehouse.s3.endpoint", MINIO_ENDPOINT) \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
        .config("spark.hadoop.fs.s3a.fast.upload", "true") \
        .config("spark.hadoop.fs.s3a.connection.maximum", "100") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.sql.parquet.enableVectorizedReader", "false") \
        .getOrCreate()


def get_s3_client():
    return boto3.client(
        "s3", endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY, aws_secret_access_key=MINIO_SECRET_KEY,
        verify=False
    )


def init_silver_table_if_needed(spark, branch_name="main"):
    """Đảm bảo namespace + bảng Silver tồn tại, và tự bổ sung cột mới nếu cần."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    create_sql = f"""
        CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
            source_file_id BIGINT,
            upload_id BIGINT,
            source_checksum_sha256 STRING,
            dataset_type STRING,
            file_nguon STRING,
            ma_chi_tieu STRING,
            nhom_don_vi STRING,
            quy_danh_gia STRING,
            noi_dung_muc_tieu STRING,
            dinh_ky_thu_thap STRING,
            muc_dang_ky STRING,
            muc_dang_ky_numeric DOUBLE,
            muc_dat STRING,
            muc_dat_numeric DOUBLE,
            thoi_gian_kpi STRING,
            ty_le_hoan_thanh_numeric DOUBLE,
            so_ho_so DOUBLE,
            thoi_gian_xu_ly_tb_gio DOUBLE,
            diem_hai_long DOUBLE,
            so_loi DOUBLE,
            chi_phi_trieu DOUBLE,
            nhom_rui_ro STRING,
            ghi_chu STRING,
            ket_qua_he_thong STRING,
            hanh_dong_khac_phuc STRING,
            minh_chung_type STRING,
            minh_chung_path STRING,
            checksum_sha256 STRING,
            thoi_gian_ingest_silver TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (quy_danh_gia)
    """

    try:
        spark.sql(create_sql)
        print(f"✅ Đã đảm bảo bảng {SILVER_TABLE} tồn tại.")
    except Exception as exc:
        error_text = str(exc).lower()
        if any(token in error_text for token in ["notfoundexception", "metadata", "input stream", "no such file or directory"]):
            print(f"⚠️ Bảng {SILVER_TABLE} có metadata Iceberg bị hỏng hoặc thiếu. Đang dọn dẹp key trong Nessie catalog...")
            delete_nessie_orphaned_key(SILVER_TABLE, branch_name)
            delete_nessie_orphaned_key(SILVER_TABLE, "main")
            try:
                spark.sql(f"DROP TABLE IF EXISTS {SILVER_TABLE}")
            except Exception:
                pass
            spark.sql(create_sql)
            print(f"✅ Đã tạo lại bảng {SILVER_TABLE}.")
        else:
            raise

    # Schema evolution
    try:
        existing_columns = {f.name for f in spark.table(SILVER_TABLE).schema.fields}
        new_columns = {
            "source_file_id": "BIGINT",
            "upload_id": "BIGINT",
            "source_checksum_sha256": "STRING",
            "dataset_type": "STRING",
            "noi_dung_muc_tieu": "STRING",
            "nguyen_nhan": "STRING",
            "hanh_dong_khac_phuc": "STRING",
            "muc_dang_ky_numeric": "DOUBLE",
            "muc_dat_numeric": "DOUBLE",
            "thoi_gian_kpi": "STRING",
            "ty_le_hoan_thanh_numeric": "DOUBLE",
            "so_ho_so": "DOUBLE",
            "thoi_gian_xu_ly_tb_gio": "DOUBLE",
            "diem_hai_long": "DOUBLE",
            "so_loi": "DOUBLE",
            "chi_phi_trieu": "DOUBLE",
            "nhom_rui_ro": "STRING",
            "ghi_chu": "STRING",
            "minh_chung_type": "STRING",
            "minh_chung_path": "STRING",
        }
        for col_name, col_type in new_columns.items():
            if col_name not in existing_columns:
                print(f"🔧 Đang bổ sung cột '{col_name}' vào bảng {SILVER_TABLE}...")
                spark.sql(f"ALTER TABLE {SILVER_TABLE} ADD COLUMN {col_name} {col_type}")
    except Exception:
        pass


def dedup_by_business_key(df_bronze):
    """Dedup theo khóa nghiệp vụ (ma_chi_tieu, quy_danh_gia)."""
    df_with_ts = df_bronze.withColumn("thoi_gian_ingest_silver", current_timestamp())
    w = Window.partitionBy("ma_chi_tieu", "quy_danh_gia").orderBy(desc("thoi_gian_ingest_silver"))
    df_ranked = df_with_ts.withColumn("_rn", row_number().over(w))

    df_staging  = df_ranked.filter("_rn = 1").drop("_rn")
    df_discarded = df_ranked.filter("_rn > 1").drop("_rn")

    return df_staging, df_discarded


def save_discarded_duplicates(df_discarded, s3_client):
    """Ghi lại các bản ghi bị loại do trùng khóa nghiệp vụ."""
    dup_count = df_discarded.count()
    if dup_count == 0:
        return

    timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
    discard_path = f"s3a://university-lakehouse/{BRONZE_DISCARDED_PREFIX}discarded_{timestamp_str}.parquet"

    print(
        f"⚠️ CẢNH BÁO: phát hiện {dup_count} bản ghi trùng (ma_chi_tieu, quy_danh_gia). "
        f"Chỉ giữ lại bản MỚI NHẤT theo thoi_gian_ingest_silver."
    )
    df_discarded.write.mode("overwrite").parquet(discard_path)
    print(f"📝 Đã ghi {dup_count} bản ghi bị loại vào '{discard_path}'.")


def archive_processed_bronze_files(s3_client, keys=None):
    """Sau khi merge vào main THÀNH CÔNG, chuyển Parquet Bronze sang bronze_archive/."""
    if keys is None:
        resp = s3_client.list_objects_v2(Bucket=MINIO_BUCKET_NAME, Prefix=BRONZE_PREFIX)
        contents = [obj for obj in resp.get("Contents", []) if obj["Key"].endswith(".parquet")]
    else:
        contents = [{"Key": key} for key in keys]
    if not contents:
        return

    for obj in contents:
        key = obj["Key"]
        archive_key = key.replace(BRONZE_PREFIX, BRONZE_ARCHIVE_PREFIX, 1)
        s3_client.copy_object(
            Bucket=MINIO_BUCKET_NAME,
            CopySource=f"{MINIO_BUCKET_NAME}/{key}",
            Key=archive_key,
        )
        s3_client.delete_object(Bucket=MINIO_BUCKET_NAME, Key=key)

    print(f"🗑️ Đã archive {len(contents)} file Parquet Bronze sang '{BRONZE_ARCHIVE_PREFIX}'.")


def run_bronze_to_silver(spark, run_id="", source_file_id=0):
    """Thực thi toàn bộ luồng Bronze -> Silver trên SparkSession được truyền vào."""
    # Đảm bảo bảng Silver luôn tồn tại trên main
    init_silver_table_if_needed(spark, "main")

    s3_client = get_s3_client()
    prefix = f"{BRONZE_PREFIX}source_file_id={source_file_id}/" if source_file_id else BRONZE_PREFIX
    resp = s3_client.list_objects_v2(Bucket=MINIO_BUCKET_NAME, Prefix=prefix)
    parquet_contents = [obj["Key"] for obj in resp.get("Contents", []) if obj["Key"].endswith(".parquet")]
    
    if not parquet_contents:
        print(f"ℹ️ Không tìm thấy file Bronze Parquet nào mới trong '{BRONZE_PREFIX}'. Bỏ qua bước Silver (chờ Ingestion).")
        return True

    print(f"📁 Tìm thấy {len(parquet_contents)} file Bronze Parquet cần nạp vào Silver...")
    bronze_parquet_path = f"s3a://{MINIO_BUCKET_NAME}/{prefix}*.parquet"
    branch_name = make_branch_name("ingest_bronze_silver")

    try:
        spark.catalog.clearCache()
        create_branch(spark, branch_name, from_ref="main")
        use_branch(spark, branch_name)

        init_silver_table_if_needed(spark, branch_name)

        from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
        bronze_schema = StructType([
            StructField("source_file_id", LongType(), True),
            StructField("upload_id", LongType(), True),
            StructField("source_checksum_sha256", StringType(), True),
            StructField("dataset_type", StringType(), True),
            StructField("file_nguon", StringType(), True),
            StructField("ma_chi_tieu", StringType(), True),
            StructField("nhom_don_vi", StringType(), True),
            StructField("quy_danh_gia", StringType(), True),
            StructField("noi_dung_muc_tieu", StringType(), True),
            StructField("dinh_ky_thu_thap", StringType(), True),
            StructField("muc_dang_ky", StringType(), True),
            StructField("muc_dang_ky_numeric", DoubleType(), True),
            StructField("muc_dat", StringType(), True),
            StructField("muc_dat_numeric", DoubleType(), True),
            StructField("thoi_gian_kpi", StringType(), True),
            StructField("ty_le_hoan_thanh_numeric", DoubleType(), True),
            StructField("so_ho_so", DoubleType(), True),
            StructField("thoi_gian_xu_ly_tb_gio", DoubleType(), True),
            StructField("diem_hai_long", DoubleType(), True),
            StructField("so_loi", DoubleType(), True),
            StructField("chi_phi_trieu", DoubleType(), True),
            StructField("nhom_rui_ro", StringType(), True),
            StructField("ghi_chu", StringType(), True),
            StructField("ket_qua_he_thong", StringType(), True),
            StructField("nguyen_nhan", StringType(), True),
            StructField("hanh_dong_khac_phuc", StringType(), True),
            StructField("minh_chung_type", StringType(), True),
            StructField("minh_chung_path", StringType(), True),
            StructField("checksum_sha256", StringType(), True),
            # Sprint 1 compatibility envelope. Silver does not promote these
            # fields yet; declaring them prevents the Bronze reader from
            # dropping them before Registry/semantic promotion is introduced.
            StructField("raw_record_json", StringType(), True),
            StructField("canonical_fields_json", StringType(), True),
            StructField("extra_fields_json", StringType(), True),
            StructField("field_mappings_json", StringType(), True),
            StructField("mapping_conflicts_json", StringType(), True),
            StructField("extraction_version", StringType(), True),
            StructField("mapping_version", StringType(), True),
            StructField("raw_record_hash", StringType(), True)
        ])
        
        df_bronze = spark.read.schema(bronze_schema).parquet(bronze_parquet_path)
        df_staging, df_discarded = dedup_by_business_key(df_bronze)

        save_discarded_duplicates(df_discarded, s3_client)

        df_staging.createOrReplaceTempView("bronze_staging_view")

        spark.sql(f"""
            MERGE INTO {SILVER_TABLE} t
            USING bronze_staging_view s
            ON t.ma_chi_tieu = s.ma_chi_tieu AND t.quy_danh_gia = s.quy_danh_gia
            WHEN MATCHED THEN
              UPDATE SET
                t.source_file_id = s.source_file_id,
                t.upload_id = s.upload_id,
                t.source_checksum_sha256 = s.source_checksum_sha256,
                t.dataset_type = s.dataset_type,
                t.file_nguon = s.file_nguon,
                t.nhom_don_vi = s.nhom_don_vi,
                t.noi_dung_muc_tieu = s.noi_dung_muc_tieu,
                t.dinh_ky_thu_thap = s.dinh_ky_thu_thap,
                t.muc_dang_ky = s.muc_dang_ky,
                t.muc_dang_ky_numeric = s.muc_dang_ky_numeric,
                t.muc_dat = s.muc_dat,
                t.muc_dat_numeric = s.muc_dat_numeric,
                t.thoi_gian_kpi = s.thoi_gian_kpi,
                t.ty_le_hoan_thanh_numeric = s.ty_le_hoan_thanh_numeric,
                t.so_ho_so = s.so_ho_so,
                t.thoi_gian_xu_ly_tb_gio = s.thoi_gian_xu_ly_tb_gio,
                t.diem_hai_long = s.diem_hai_long,
                t.so_loi = s.so_loi,
                t.chi_phi_trieu = s.chi_phi_trieu,
                t.nhom_rui_ro = s.nhom_rui_ro,
                t.ghi_chu = s.ghi_chu,
                t.ket_qua_he_thong = s.ket_qua_he_thong,
                t.nguyen_nhan = s.nguyen_nhan,
                t.hanh_dong_khac_phuc = s.hanh_dong_khac_phuc,
                t.minh_chung_type = s.minh_chung_type,
                t.minh_chung_path = s.minh_chung_path,
                t.checksum_sha256 = s.checksum_sha256,
                t.thoi_gian_ingest_silver = s.thoi_gian_ingest_silver
            WHEN NOT MATCHED THEN
              INSERT (
                source_file_id, upload_id, source_checksum_sha256, dataset_type,
                file_nguon, ma_chi_tieu, nhom_don_vi, quy_danh_gia, noi_dung_muc_tieu,
                dinh_ky_thu_thap, muc_dang_ky, muc_dang_ky_numeric, muc_dat, muc_dat_numeric,
                thoi_gian_kpi, ty_le_hoan_thanh_numeric, so_ho_so, thoi_gian_xu_ly_tb_gio,
                diem_hai_long, so_loi, chi_phi_trieu, nhom_rui_ro, ghi_chu,
                ket_qua_he_thong, nguyen_nhan, hanh_dong_khac_phuc, minh_chung_type, minh_chung_path, checksum_sha256,
                thoi_gian_ingest_silver
              )
              VALUES (
                s.source_file_id, s.upload_id, s.source_checksum_sha256, s.dataset_type,
                s.file_nguon, s.ma_chi_tieu, s.nhom_don_vi, s.quy_danh_gia, s.noi_dung_muc_tieu,
                s.dinh_ky_thu_thap, s.muc_dang_ky, s.muc_dang_ky_numeric, s.muc_dat, s.muc_dat_numeric,
                s.thoi_gian_kpi, s.ty_le_hoan_thanh_numeric, s.so_ho_so, s.thoi_gian_xu_ly_tb_gio,
                s.diem_hai_long, s.so_loi, s.chi_phi_trieu, s.nhom_rui_ro, s.ghi_chu,
                s.ket_qua_he_thong, s.nguyen_nhan, s.hanh_dong_khac_phuc, s.minh_chung_type, s.minh_chung_path, s.checksum_sha256,
                s.thoi_gian_ingest_silver
              )
        """)
        print(f"✅ Đã ghi/cập nhật dữ liệu vào bảng Iceberg trên branch '{branch_name}'.")

        check_quality_silver(spark, SILVER_TABLE)
        merge_branch_to_main(spark, branch_name)
        use_main(spark)

        archive_processed_bronze_files(s3_client, parquet_contents)

        print("\n📊 CHI TIẾT DỮ LIỆU TRONG BẢNG ICEBERG SILVER (main):")
        spark.sql(f"""
            SELECT ma_chi_tieu, nhom_don_vi, quy_danh_gia, dinh_ky_thu_thap, muc_dang_ky, muc_dat, ket_qua_he_thong
            FROM {SILVER_TABLE}
            ORDER BY nhom_don_vi, ma_chi_tieu
        """).show(20, truncate=False)

        try:
            om_client = get_client()
            bronze_fqn = ensure_bronze_table(om_client)
            silver_fqn = "lakehouse-trino.lakehouse.silver.kpi_cusc_master"
            push_lineage_safe(
                om_client, bronze_fqn, silver_fqn,
                sql_query=(
                    "MERGE INTO lakehouse.silver.kpi_cusc_master t "
                    "USING bronze_staging_view s ON t.ma_chi_tieu = s.ma_chi_tieu AND t.quy_danh_gia = s.quy_danh_gia "
                    "WHEN MATCHED THEN UPDATE * WHEN NOT MATCHED THEN INSERT *"
                ),
                description="Nạp dữ liệu KPI từ Bronze vào Iceberg Silver",
            )
        except Exception as e:
            print(f"⚠️ Không đẩy được lineage lên OpenMetadata (bỏ qua): {e}")

        return True

    except DataQualityError as dqe:
        use_main(spark)
        err_msg = f"Kiểm tra chất lượng thất bại: {dqe}"
        print(f"❌ DỮ LIỆU KHÔNG ĐẠT CHẤT LƯỢNG: {dqe}")
        update_pipeline_error(run_id, err_msg)
        raise dqe

    except Exception as e:
        use_main(spark)
        print(f"❌ Lỗi xử lý đường ống Silver: {str(e)}")
        raise e


def main():
    parser = argparse.ArgumentParser(description="Bronze to Silver")
    parser.add_argument("--run_id", type=str, help="Airflow DAG Run ID", default="")
    parser.add_argument("--source_file_id", type=int, default=0)
    args = parser.parse_args()

    sys.stdout.reconfigure(encoding='utf-8')
    spark = get_spark_session()
    try:
        run_bronze_to_silver(spark, args.run_id, args.source_file_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
