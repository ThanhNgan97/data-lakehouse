"""Receipt tests use an in-memory S3 fake; no storage or ingestion calls."""
import copy
import io
import json
from types import SimpleNamespace
import unittest

from botocore.exceptions import ClientError
from api_run_receipt import ApiRunReceiptStore, receipt_key, source_hash


CONFIG = SimpleNamespace(dataset="education.learning_outcomes", bronze_prefix="bronze/api/learning/")
URL = "http://mock/api/learning"


class MemoryS3:
    def __init__(self):
        self.objects = {}
        self.writes = 0

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, ContentType):
        self.objects[Key] = Body
        self.writes += 1


def committed_result(batch="batch_one"):
    return SimpleNamespace(dataset_id=CONFIG.dataset, status="COMMITTED", batch_id=batch,
        fetched_count=2, checkpoint_after=SimpleNamespace(version=2, last_batch_id=batch),
        bronze_result=SimpleNamespace(batch_id=batch,
            object_key=f"{CONFIG.bronze_prefix}batch_id={batch}/data.parquet"))


class ApiRunReceiptTest(unittest.TestCase):
    def setUp(self):
        self.s3 = MemoryS3()
        self.store = ApiRunReceiptStore(self.s3, "test-bucket")
        self.args = ("universal", "run-1", CONFIG)

    def begin(self):
        return self.store.begin(*self.args, URL)

    def complete(self, result=None):
        self.begin()
        return self.store.complete(*self.args, URL, result or committed_result())

    def test_identity_separates_dag_run_and_dataset(self):
        keys = {receipt_key("dag", "run", "a"), receipt_key("other", "run", "a"),
                receipt_key("dag", "other", "a"), receipt_key("dag", "run", "b")}
        self.assertEqual(len(keys), 4)

    def test_missing_required_receipt_does_not_fall_back(self):
        with self.assertRaises(RuntimeError):
            self.store.committed(*self.args, URL)
        self.assertEqual(self.s3.writes, 0)

    def test_started_interruption_blocks_refetch(self):
        self.begin()
        with self.assertRaisesRegex(RuntimeError, "interrupted"):
            self.begin()
        self.assertEqual(self.s3.writes, 1)

    def test_committed_receipt_reused_without_mutation(self):
        receipt = self.complete()
        before = self.s3.writes
        self.assertEqual(self.begin(), receipt)
        self.assertEqual(self.store.committed(*self.args, URL)["batch_id"], "batch_one")
        self.assertEqual(self.s3.writes, before)

    def test_no_change_never_exposes_old_checkpoint_batch(self):
        self.begin()
        result = SimpleNamespace(status="NO_CHANGE", dataset_id=CONFIG.dataset, fetched_count=0,
            checkpoint_after=SimpleNamespace(version=4, last_batch_id="old_batch"))
        receipt = self.store.complete(*self.args, URL, result)
        self.assertIsNone(receipt["batch_id"])
        self.assertEqual(self.begin()["status"], "NO_CHANGE")
        with self.assertRaisesRegex(RuntimeError, "no committed"):
            self.store.committed(*self.args, URL)

    def test_source_change_is_refused(self):
        self.complete()
        with self.assertRaisesRegex(RuntimeError, "source changed"):
            self.store.begin(*self.args, URL + "/other")

    def test_receipt_has_no_url_or_credential(self):
        value = self.begin()
        self.assertEqual(value["source_sha256"], source_hash(URL))
        self.assertNotIn(URL, json.dumps(value))

    def test_checkpoint_bronze_and_dataset_must_match(self):
        for change in ("batch", "object", "checkpoint", "dataset"):
            with self.subTest(change=change):
                self.setUp()
                self.begin()
                result = committed_result()
                if change == "batch": result.bronze_result.batch_id = "other"
                if change == "object": result.bronze_result.object_key = "outside/warehouse"
                if change == "checkpoint": result.checkpoint_after.last_batch_id = "other"
                if change == "dataset": result.dataset_id = "other"
                with self.assertRaises(RuntimeError):
                    self.store.complete(*self.args, URL, result)
                self.assertEqual(self.store.load(*self.args)["status"], "STARTED")

    def test_terminal_receipt_cannot_be_replaced_by_another_batch(self):
        self.complete()
        with self.assertRaisesRegex(RuntimeError, "replace"):
            self.store.complete(*self.args, URL, committed_result("batch_two"))
        self.assertEqual(self.store.committed(*self.args, URL)["batch_id"], "batch_one")

    def test_tampered_identity_count_key_and_extra_fields_fail_closed(self):
        original = self.complete()
        for field, value in [("run_id", "other"), ("dag_id", "other"),
                ("dataset_id", "other"), ("record_count", 0), ("record_count", True),
                ("bronze_object_key", "other"), ("contract_version", "old"),
                ("source_api_key", "must-not-be-stored"), ("status", "unknown")]:
            with self.subTest(field=field, value=value):
                tampered = dict(original, **{field: value})
                key = receipt_key("universal", "run-1", CONFIG.dataset)
                self.s3.objects[key] = json.dumps(tampered).encode()
                with self.assertRaises(RuntimeError):
                    self.store.load(*self.args)

    def test_finalize_failure_leaves_started_receipt(self):
        self.begin()
        original_put = self.s3.put_object
        self.s3.put_object = lambda **kw: (_ for _ in ()).throw(RuntimeError("write unavailable"))
        with self.assertRaisesRegex(RuntimeError, "write unavailable"):
            self.store.complete(*self.args, URL, committed_result())
        self.s3.put_object = original_put
        with self.assertRaisesRegex(RuntimeError, "interrupted"):
            self.begin()
