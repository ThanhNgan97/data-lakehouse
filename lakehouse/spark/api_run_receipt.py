"""Ozone receipts binding a Universal API run to its committed Bronze batch.

This is not a distributed lock. Callers must serialize writes for a dataset.
An interrupted STARTED receipt fails closed; never infer its batch from latest.
"""
import hashlib
import json

from botocore.exceptions import ClientError


VERSION = "universal_api_run_v1"
FIELDS = {"contract_version", "dag_id", "run_id", "dataset_id", "source_sha256",
          "status", "batch_id", "bronze_object_key", "record_count",
          "checkpoint_version_after"}


def source_hash(url):
    return hashlib.sha256(url.encode("utf-8")).hexdigest()


def receipt_key(dag_id, run_id, dataset_id):
    for value in (dag_id, run_id, dataset_id):
        if not isinstance(value, str) or not value:
            raise ValueError("Receipt identity must be nonempty strings")
    identity = json.dumps([dag_id, run_id, dataset_id], separators=(",", ":"))
    return "orchestration/api_runs/" + hashlib.sha256(identity.encode()).hexdigest() + ".json"


def validate_receipt(value, dag_id, run_id, config):
    if not isinstance(value, dict) or set(value) != FIELDS:
        raise RuntimeError("Invalid API run receipt structure")
    if (value["contract_version"] != VERSION or value["dag_id"] != dag_id
            or value["run_id"] != run_id or value["dataset_id"] != config.dataset):
        raise RuntimeError("API run receipt identity/contract mismatch")
    sha = value["source_sha256"]
    if not isinstance(sha, str) or len(sha) != 64 or any(c not in "0123456789abcdef" for c in sha):
        raise RuntimeError("Invalid receipt source fingerprint")
    count, version = value["record_count"], value["checkpoint_version_after"]
    if version is not None and (type(version) is not int or version < 1):
        raise RuntimeError("Invalid receipt checkpoint version")
    if value["status"] == "COMMITTED":
        batch = value["batch_id"]
        if (not isinstance(batch, str) or not batch or any(c not in
                "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for c in batch)
                or value["bronze_object_key"] != f"{config.bronze_prefix}batch_id={batch}/data.parquet"
                or type(count) is not int or count <= 0 or version is None):
            raise RuntimeError("Invalid committed batch receipt")
    elif value["status"] in ("STARTED", "NO_CHANGE"):
        if value["batch_id"] is not None or value["bronze_object_key"] is not None or type(count) is not int or count != 0:
            raise RuntimeError("Noncommitted receipt cannot contain a batch")
    else:
        raise RuntimeError("Unknown API run receipt status")
    return value


class ApiRunReceiptStore:
    def __init__(self, client=None, bucket=None):
        if client is None:
            from bronze_writer import get_s3_client
            client = get_s3_client()
        if bucket is None:
            from env_config import S3_BUCKET_NAME
            bucket = S3_BUCKET_NAME
        self.client, self.bucket = client, bucket

    def load(self, dag_id, run_id, config, optional=False):
        try:
            response = self.client.get_object(Bucket=self.bucket,
                Key=receipt_key(dag_id, run_id, config.dataset))
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if optional and code in ("NoSuchKey", "404", "NotFound"):
                return None
            raise RuntimeError("Unable to read API run receipt") from exc
        value = json.loads(response["Body"].read())
        return validate_receipt(value, dag_id, run_id, config)

    def begin(self, dag_id, run_id, config, url):
        previous = self.load(dag_id, run_id, config, optional=True)
        if previous is not None:
            if previous["source_sha256"] != source_hash(url):
                raise RuntimeError("API source changed within the same run")
            if previous["status"] == "STARTED":
                raise RuntimeError("Ingestion interrupted; preserve receipt/batch for controlled recovery")
            return previous
        value = {"contract_version": VERSION, "dag_id": dag_id, "run_id": run_id,
                 "dataset_id": config.dataset, "source_sha256": source_hash(url),
                 "status": "STARTED", "batch_id": None, "bronze_object_key": None,
                 "record_count": 0, "checkpoint_version_after": None}
        self._write(value, config)
        return value

    def complete(self, dag_id, run_id, config, url, result):
        previous = self.load(dag_id, run_id, config)
        if previous["source_sha256"] != source_hash(url):
            raise RuntimeError("API source changed within the same run")
        if result.dataset_id != config.dataset or result.status not in ("COMMITTED", "NO_CHANGE"):
            raise RuntimeError("Unexpected ingestion result identity/status")
        value = dict(previous, status=result.status, record_count=result.fetched_count,
                     checkpoint_version_after=getattr(result.checkpoint_after, "version", None))
        if result.status == "COMMITTED":
            bronze = result.bronze_result
            if bronze is None or bronze.batch_id != result.batch_id:
                raise RuntimeError("Committed result lacks consistent Bronze evidence")
            if (result.checkpoint_after is None
                    or result.checkpoint_after.last_batch_id != result.batch_id):
                raise RuntimeError("Committed checkpoint and Bronze batch disagree")
            value.update(batch_id=bronze.batch_id, bronze_object_key=bronze.object_key)
        validate_receipt(value, dag_id, run_id, config)
        if previous["status"] != "STARTED":
            if previous != value:
                raise RuntimeError("Refuse to replace a completed API receipt")
            return previous
        self._write(value, config)
        return value

    def _write(self, value, config):
        validate_receipt(value, value["dag_id"], value["run_id"], config)
        self.client.put_object(Bucket=self.bucket,
            Key=receipt_key(value["dag_id"], value["run_id"], config.dataset),
            Body=json.dumps(value, sort_keys=True).encode("utf-8"), ContentType="application/json")

    def committed(self, dag_id, run_id, config, url):
        value = self.load(dag_id, run_id, config)
        if value["source_sha256"] != source_hash(url):
            raise RuntimeError("API source changed within the same run")
        if value["status"] != "COMMITTED":
            raise RuntimeError("This run has no committed Bronze batch")
        return value
