"""Build the Silver snapshot on a Nessie candidate branch."""

from pyspark.sql import functions as F

from api_dataset_registry import get_dataset_config
from env_config import S3_BUCKET_NAME
from nessie_catalog_utils import create_branch, use_branch, use_main


DATASET = "education.student_course_results"


def initialize_silver(spark, config):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
    fields = ", ".join(
        f"`{field.name.lower()}` {field.dataType.simpleString()}"
        for field in config.spark_source_schema
    )
    fields += ", _batch_id STRING, _record_checksum STRING"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {config.silver_table} ({fields}) USING iceberg")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {config.quarantine_table} "
        f"({fields}, rejection_reason STRING) USING iceberg"
    )


def prepare_student_course_results(spark, batch_id, *, merge_to_main, candidate_branch):
    if merge_to_main or not candidate_branch:
        raise ValueError("Student course results require a governed candidate branch")
    config = get_dataset_config(DATASET, "0.2.0")
    path = f"s3a://{S3_BUCKET_NAME}/{config.bronze_prefix}batch_id={batch_id}/data.parquet"
    use_main(spark)
    create_branch(spark, candidate_branch, from_ref="main")
    use_branch(spark, candidate_branch)
    try:
        # The API contract already requires all CSV fields and unique snapshot row IDs.
        source = spark.read.parquet(path).select(
            *(F.col(name).alias(name.lower()) for name in config.source_fields),
            "_batch_id",
            "_record_checksum",
        )
        source.createOrReplaceTempView("incoming_student_course_results")
        spark.sql(f"""
            MERGE INTO {config.silver_table} AS target
            USING incoming_student_course_results AS source
            ON target.record_id = source.record_id
            WHEN MATCHED AND source.updated_at > target.updated_at THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        return {"candidate_branch": candidate_branch}
    finally:
        use_main(spark)
