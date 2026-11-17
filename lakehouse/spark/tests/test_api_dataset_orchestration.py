import hashlib
import os
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import api_dataset_orchestration as runner

from api_dataset_registry import (
    DATASETS,
    LEARNING_OUTCOMES_DATASET,
    TEACHING_PROGRESS_DATASET,
    KPI_CUSC_DATASET,
    get_dataset_config,
)
from api_dataset_orchestration import (
    COMMANDS,
    deterministic_batch_id,
    require_orchestration_config,
    source_api_url,
)


class ApiDatasetOrchestrationTest(
    unittest.TestCase
):
    def test_registered_datasets_declare_orchestration(
        self,
    ):
        self.assertEqual(
            {name for name, config in DATASETS.items() if config.orchestration_ready},
            {
                LEARNING_OUTCOMES_DATASET,
                TEACHING_PROGRESS_DATASET,
                KPI_CUSC_DATASET,
            },
        )

        for dataset_id in (LEARNING_OUTCOMES_DATASET, TEACHING_PROGRESS_DATASET, KPI_CUSC_DATASET):
            config = require_orchestration_config(
                dataset_id
            )

            self.assertTrue(
                config.orchestration_ready
            )
            self.assertTrue(
                config.source_api_path.startswith("/")
            )
            self.assertIn(
                ":",
                config.silver_processor,
            )
            self.assertTrue(config.dbt_selector)
            if dataset_id != KPI_CUSC_DATASET:
                self.assertNotIn(":", config.dbt_selector)
            self.assertTrue(
                config.gold_table.startswith(
                    "lakehouse.gold."
                )
            )

    def test_kpi_registration_does_not_bypass_sandbox_preflight(self):
        config = require_orchestration_config(KPI_CUSC_DATASET)
        self.assertTrue(config.orchestration_ready)
        self.assertEqual(config.dbt_selector,"tag:kpi")
        with patch("kpi_api_scope.require_api_scope",side_effect=RuntimeError("outside sandbox")), patch.object(runner,"fetch_incremental_payload") as fetch:
            with self.assertRaises(RuntimeError):runner.command_api_preflight(config,"run")
            fetch.assert_not_called()

    def test_learning_route(self):
        config = get_dataset_config(
            LEARNING_OUTCOMES_DATASET
        )

        self.assertEqual(
            config.source_api_path,
            "/api/v1/education/learning-outcomes",
        )
        self.assertEqual(
            config.silver_processor,
            (
                "spark_learning_outcomes_to_silver:"
                "process_learning_outcomes_batch"
            ),
        )
        self.assertEqual(
            config.dbt_selector,
            "agg_learning_outcomes_by_period",
        )
        self.assertEqual(
            config.gold_table,
            (
                "lakehouse.gold."
                "learning_outcomes_metrics"
            ),
        )

    def test_teaching_route(self):
        config = get_dataset_config(
            TEACHING_PROGRESS_DATASET
        )

        self.assertEqual(
            config.source_api_path,
            "/api/v1/education/teaching-progress",
        )
        self.assertEqual(
            config.silver_processor,
            (
                "spark_teaching_progress_to_silver:"
                "process_teaching_progress_batch"
            ),
        )
        self.assertEqual(
            config.dbt_selector,
            "fct_teaching_progress",
        )
        self.assertEqual(
            config.gold_table,
            (
                "lakehouse.gold."
                "teaching_progress_metrics"
            ),
        )

    def test_invalid_dataset_fails_immediately(
        self,
    ):
        with self.assertRaises(ValueError):
            require_orchestration_config(
                "education.not_registered"
            )

    def test_deterministic_batch_id_is_retry_stable(
        self,
    ):
        first = deterministic_batch_id(
            LEARNING_OUTCOMES_DATASET,
            "manual__day7_5_test",
        )
        second = deterministic_batch_id(
            LEARNING_OUTCOMES_DATASET,
            "manual__day7_5_test",
        )

        self.assertEqual(first, second)
        self.assertTrue(
            first.startswith("airflow_api_")
        )
        self.assertEqual(
            len(first),
            len("airflow_api_") + 20,
        )

    def test_batch_identity_changes_by_dataset_and_run(
        self,
    ):
        a = deterministic_batch_id(
            LEARNING_OUTCOMES_DATASET,
            "run-a",
        )
        b = deterministic_batch_id(
            TEACHING_PROGRESS_DATASET,
            "run-a",
        )
        c = deterministic_batch_id(
            LEARNING_OUTCOMES_DATASET,
            "run-b",
        )

        self.assertEqual(
            len({a, b, c}),
            3,
        )

    def test_batch_identity_matches_frozen_hash_contract(
        self,
    ):
        dataset = LEARNING_OUTCOMES_DATASET
        run_id = "manual__frozen"

        expected = (
            "airflow_api_"
            + hashlib.sha256(
                f"{dataset}\n{run_id}".encode(
                    "utf-8"
                )
            ).hexdigest()[:20]
        )

        self.assertEqual(
            deterministic_batch_id(
                dataset,
                run_id,
            ),
            expected,
        )

    def test_exact_ten_commands(self):
        self.assertEqual(
            tuple(COMMANDS),
            (
                "api-preflight",
                "ingest-bronze",
                "validate-bronze",
                "process-silver",
                "validate-silver",
                "prepare-gold",
                "process-gold",
                "validate-gold",
                "publish-gold",
                "trino-smoke-test",
            ),
        )

    def test_source_url_uses_registry_path(
        self,
    ):
        config = get_dataset_config(
            TEACHING_PROGRESS_DATASET
        )

        url = source_api_url(config)

        self.assertTrue(
            url.endswith(
                config.source_api_path
            )
        )

    def test_delete_support_is_preserved(self):
        learning = get_dataset_config(
            LEARNING_OUTCOMES_DATASET
        )
        teaching = get_dataset_config(
            TEACHING_PROGRESS_DATASET
        )

        self.assertTrue(
            learning.delete_supported
        )
        self.assertFalse(
            teaching.delete_supported
        )

    def test_universal_batch_is_pinned_even_if_latest_checkpoint_changes(self):
        config = get_dataset_config(LEARNING_OUTCOMES_DATASET)
        token = runner._RECEIPT_DAG_ID.set("universal")
        try:
            with patch("api_run_receipt.ApiRunReceiptStore") as store, patch.object(runner, "_latest_committed_batch_id", return_value="newer") as latest:
                store.return_value.committed.return_value = {"batch_id": "this_run"}
                self.assertEqual(runner._batch_for_run(config, "run"), "this_run")
                latest.assert_not_called()
        finally:
            runner._RECEIPT_DAG_ID.reset(token)

    def test_universal_missing_receipt_never_reads_latest(self):
        config = get_dataset_config(LEARNING_OUTCOMES_DATASET)
        token = runner._RECEIPT_DAG_ID.set("universal")
        try:
            with patch("api_run_receipt.ApiRunReceiptStore") as store, patch.object(runner, "_latest_committed_batch_id") as latest:
                store.return_value.committed.side_effect = RuntimeError("missing receipt")
                with self.assertRaisesRegex(RuntimeError, "missing receipt"):
                    runner._batch_for_run(config, "run")
                latest.assert_not_called()
        finally:
            runner._RECEIPT_DAG_ID.reset(token)

    def test_legacy_api_batch_selection_is_unchanged(self):
        config = get_dataset_config(LEARNING_OUTCOMES_DATASET)
        with patch.object(runner, "_latest_committed_batch_id", return_value="legacy"):
            self.assertEqual(runner._batch_for_run(config, "run"), "legacy")

    def test_terminal_ingestion_retry_never_fetches_or_starts_spark(self):
        config = get_dataset_config(LEARNING_OUTCOMES_DATASET)
        token = runner._RECEIPT_DAG_ID.set("universal")
        try:
            for status in ("COMMITTED", "NO_CHANGE"):
                with self.subTest(status=status), patch("api_run_receipt.ApiRunReceiptStore") as store, patch.object(runner, "get_spark_session") as spark, patch.object(runner, "run_incremental_ingestion") as ingest:
                    store.return_value.begin.return_value = {"status": status}
                    result = runner.command_ingest_bronze(config, "run")
                    self.assertEqual(result.status, status)
                    spark.assert_not_called()
                    ingest.assert_not_called()
        finally:
            runner._RECEIPT_DAG_ID.reset(token)

    def test_ingestion_finalizes_receipt_only_from_its_result(self):
        config = get_dataset_config(LEARNING_OUTCOMES_DATASET)
        result = SimpleNamespace(status="NO_CHANGE", fetched_count=0, updated_after=None,
                               checkpoint_before=None, checkpoint_after=None)
        token = runner._RECEIPT_DAG_ID.set("universal")
        try:
            with patch("api_run_receipt.ApiRunReceiptStore") as store, patch.object(runner, "get_spark_session", return_value=Mock()) as spark, patch.object(runner, "run_incremental_ingestion", return_value=result):
                store.return_value.begin.return_value = {"status": "STARTED"}
                runner.command_ingest_bronze(config, "run")
                self.assertIs(store.return_value.complete.call_args.args[-1], result)
                spark.return_value.stop.assert_called_once()
        finally:
            runner._RECEIPT_DAG_ID.reset(token)

    def test_receipt_cli_no_change_returns_zero_but_legacy_exits_99(self):
        base = ["runner", "ingest-bronze", "--dataset-id", LEARNING_OUTCOMES_DATASET, "--run-id", "run"]
        result = SimpleNamespace(status="NO_CHANGE")
        for receipt in (False, True):
            args = base + (["--receipt-dag-id", "universal"] if receipt else [])
            with patch("sys.argv", args), patch.dict(os.environ, {"SOURCE_API_URL": "http://mock/api"}), patch.dict(COMMANDS, {"ingest-bronze": Mock(return_value=result)}):
                if receipt:
                    runner.main()
                else:
                    with self.assertRaises(SystemExit) as exc:
                        runner.main()
                    self.assertEqual(exc.exception.code, 99)
                self.assertIsNone(runner._RECEIPT_DAG_ID.get())

    def test_missing_receipt_blocks_gold_before_dispatch(self):
        command = Mock()
        args = ["runner", "prepare-gold", "--dataset-id", LEARNING_OUTCOMES_DATASET,
                "--run-id", "run", "--receipt-dag-id", "universal"]
        with patch("sys.argv", args), patch.dict(os.environ, {"SOURCE_API_URL": "http://mock/api"}), patch.dict(COMMANDS, {"prepare-gold": command}), patch("api_run_receipt.ApiRunReceiptStore") as store:
            store.return_value.committed.side_effect = RuntimeError("missing receipt")
            with self.assertRaisesRegex(RuntimeError, "missing receipt"):
                runner.main()
            command.assert_not_called()
            self.assertIsNone(runner._RECEIPT_DAG_ID.get())

    def test_bronze_validation_uses_pinned_key_and_rejects_count_drift(self):
        config = get_dataset_config(LEARNING_OUTCOMES_DATASET)
        receipt = {"batch_id": "pinned", "record_count": 2}
        frame = SimpleNamespace(index=[0])
        with patch.object(runner, "_committed_run_receipt", return_value=receipt), patch.object(runner, "read_parquet_object", return_value=frame) as read, patch.object(runner, "_latest_committed_batch_id") as latest:
            with self.assertRaisesRegex(RuntimeError, "count differs"):
                runner.command_validate_bronze(config, "run")
            read.assert_called_once_with(config.bronze_prefix + "batch_id=pinned/data.parquet")
            latest.assert_not_called()

    def test_api_smoke_queries_all_outputs_for_both_datasets(self):
        expected = {
            LEARNING_OUTCOMES_DATASET: ["learning_outcomes_metrics", "learning_outcomes_by_period"],
            TEACHING_PROGRESS_DATASET: ["teaching_progress_metrics"],
        }
        for dataset, tables in expected.items():
            with self.subTest(dataset=dataset), patch.object(runner, "_trino_scalar_count", return_value=1) as query:
                runner.command_trino_smoke_test(get_dataset_config(dataset), "run")
                self.assertEqual([call.args[0] for call in query.call_args_list],
                                 ["SELECT count(*) FROM lakehouse.gold." + table for table in tables])

    def test_api_smoke_propagates_query_failure_and_empty_output(self):
        config = get_dataset_config(LEARNING_OUTCOMES_DATASET)
        for effect in ([1, RuntimeError("Mart unavailable")], [1, 0]):
            with self.subTest(effect=effect), patch.object(runner, "_trino_scalar_count", side_effect=effect), self.assertRaises(RuntimeError):
                runner.command_trino_smoke_test(config, "run")


if __name__ == "__main__":
    unittest.main(verbosity=2)
