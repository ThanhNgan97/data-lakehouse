"""Replace an isolated Silver snapshot with the current extract."""

from pyspark.sql import functions as F

from api_dataset_registry import get_dataset_config
from env_config import S3_BUCKET_NAME
from nessie_catalog_utils import create_branch, use_branch, use_main


def prepare_stdsv(spark, batch_id, *, merge_to_main, candidate_branch):
    return prepare_snapshot(
        spark, batch_id, config=get_dataset_config("education.stdsv"),
        merge_to_main=merge_to_main, candidate_branch=candidate_branch,
    )


def prepare_snapshot(spark, batch_id, *, config, merge_to_main, candidate_branch):
    if merge_to_main or not candidate_branch:
        raise ValueError("Snapshot replacement requires a governed candidate branch")
    path = f"s3a://{S3_BUCKET_NAME}/{config.bronze_prefix}batch_id={batch_id}/data.parquet"
    use_main(spark)
    create_branch(spark, candidate_branch, from_ref="main")
    use_branch(spark, candidate_branch)
    try:
        source = spark.read.parquet(path).select(
            *(F.col(name).alias(name.lower()) for name in config.source_fields),
            "_batch_id",
            "_record_checksum",
        )
        source.writeTo(config.silver_table).overwrite(F.lit(True))
        return {"candidate_branch": candidate_branch}
    finally:
        use_main(spark)
