"""C1 regression only: no Spark session, network, storage or dashboard import."""
import ast
import importlib.util
import os
import hashlib
import json
import tempfile
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from airflow.models import TaskInstance
from airflow.ti_deps.dep_context import DepContext
from airflow.ti_deps.deps.trigger_rule_dep import TriggerRuleDep
from airflow.utils.trigger_rule import TriggerRule
from ai_dataset_router import RoutingDecision, route_dataset, profile_with_rule_fallback
from generic_silver_merge import build_merge_sql
from pydantic import ValidationError
from superset_dataset_generator import generate_superset_dataset_yaml


DAG_FILE = Path(os.environ.get("UNIVERSAL_C1_DAG_FILE",
    Path(__file__).resolve().parents[2] / "dags/universal_lakehouse_pipeline.py"))
SPEC = importlib.util.spec_from_file_location("universal_c1_under_test", DAG_FILE)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


def context(route="generic_dynamic", path="fixture.csv", gold="lakehouse.gold.fixture"):
    values = {"route_target": route, "input_path": path, "target_silver_table": "lakehouse.silver.fixture",
              "target_gold_table": gold}
    ti = Mock()
    ti.xcom_pull.side_effect = lambda task_ids, key: values.get(key)
    return {"ti": ti}


def decision(**changes):
    values = dict(dataset_domain="education", dataset_entity="student_tuition",
        route_target="generic_dynamic", target_silver_table="lakehouse.silver.student_tuition",
        target_quarantine_table="lakehouse.silver.student_tuition_quarantine",
        target_gold_table="lakehouse.gold.student_tuition_summary", business_keys=["student_id"],
        dimension_columns=["faculty"], metric_columns=["amount_paid"],
        suggested_visualizations=[], fallback_used=True, reasoning="Offline regression fixture")
    values.update(changes)
    return RoutingDecision(**values)


def bash_commands(path):
    result = {}
    for node in ast.walk(ast.parse(Path(path).read_text(encoding="utf-8"))):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "BashOperator":
            kw = {k.arg: k.value for k in node.keywords}
            task = ast.literal_eval(kw["task_id"])
            if task != "run_registered_api":
                result[task] = ast.dump(kw["bash_command"], include_attributes=False)
    return result


class FileBranchRegressionTest(unittest.TestCase):
    def test_file_processor_commands_match_pre_universal_baseline(self):
        baseline = os.environ.get("UNIVERSAL_C1_BASELINE_DAG")
        if not baseline:
            self.fail("Run through verify_universal_regression.py to supply the pinned baseline")
        current = bash_commands(DAG_FILE)
        self.assertEqual(len(current), 4)
        previous = bash_commands(baseline)
        previous.pop("silver_to_gold")
        previous.pop("predictive_analysis")
        self.assertEqual(current, previous)

    def test_shared_smoke_and_provision_have_explicit_reviewed_changes(self):
        baseline = os.environ.get("UNIVERSAL_C1_BASELINE_DAG")
        self.assertTrue(baseline, "Pinned baseline required")
        def functions(path):
            return {n.name: ast.dump(n, include_attributes=False) for n in ast.parse(
                Path(path).read_text(encoding="utf-8")).body if isinstance(n, ast.FunctionDef)}
        left, right = functions(DAG_FILE), functions(baseline)
        for name in ("smoke_test_trino", "provision_superset_dashboard_task"):
            self.assertNotEqual(left[name], right[name])
        self.assertIn('resolved_file_outputs', left)

    def test_kpi_documents_and_structured_kpi_keep_different_routes(self):
        for suffix in ("pdf", "doc", "docx"):
            self.assertEqual(MODULE.determine_branch(**context("legacy_kpi", "fixture." + suffix)),
                             "kpi_flow.ingest_bronze")
        self.assertEqual(MODULE.determine_branch(**context("legacy_kpi", "fixture.csv")),
                         "generic_flow.process_dynamic_silver_gold")

    def test_generic_and_relational_routes_unchanged(self):
        for route, target in (("generic_dynamic", "generic_flow.process_dynamic_silver_gold"),
                              ("relational_context", "relational_flow.process_relational_context")):
            self.assertEqual(MODULE.determine_branch(**context(route)), target)

    def test_registered_schema_file_is_explicitly_refused_not_replayed(self):
        with self.assertRaisesRegex(Exception, "No latest batch"):
            MODULE.determine_branch(**context("registered_api", "uploaded.json"))

    def test_file_input_does_not_call_api_validation_or_worker(self):
        for conf in ({"input_path": "staging/a.csv"}, {"context_id": "ctx", "airbyte_job_id": 12}):
            with patch.object(MODULE, "run_api_command") as api:
                from universal_input_contract import validate_input
                self.assertEqual(validate_input(conf), {'input_type': 'file'})
                api.assert_not_called()

    def test_file_join_and_provision_have_original_dependencies(self):
        dag = MODULE.dag
        self.assertEqual(dag.get_task("branch_router").downstream_task_ids,
            {"api_flow.api_preflight", "kpi_flow.ingest_bronze", "generic_flow.process_dynamic_silver_gold",
             "relational_flow.process_relational_context"})
        join = dag.get_task("join_and_smoke_test")
        self.assertEqual(join.upstream_task_ids,
            {"api_flow.complete", "kpi_flow.dbt_publish_gold", "generic_flow.process_dynamic_silver_gold",
             "relational_flow.process_relational_context"})
        self.assertEqual(join.trigger_rule, TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
        self.assertEqual(dag.get_task("auto_provision_superset").trigger_rule, TriggerRule.ALL_SUCCESS)


class TriggerFailureRegressionTest(unittest.TestCase):
    def passes(self, task_id, upstream_states):
        task = MODULE.dag.get_task(task_id)
        self.assertEqual(len(upstream_states), len(task.upstream_task_ids))
        tis = [SimpleNamespace(task_id=name, task=MODULE.dag.get_task(name), state=state, map_index=-1)
               for name, state in zip(sorted(task.upstream_task_ids), upstream_states)]
        ti = TaskInstance(task=task, run_id="offline_c1", map_index=-1)
        session = Mock()
        session.query.side_effect = AssertionError("Offline test must not query metadata DB")
        session.execute.side_effect = AssertionError("Offline test must not query metadata DB")
        def set_state(value, session=None):
            ti.state = value
            return True
        # Evaluate the scheduler's state transitions too: all-skipped may yield
        # no failing dependency status but must still mark the join skipped.
        with patch.object(ti, "get_dagrun", return_value=SimpleNamespace()), patch.object(ti, "set_state", side_effect=set_state):
            statuses = list(TriggerRuleDep()._get_dep_statuses(ti=ti, session=session,
                dep_context=DepContext(finished_tis=tis, flag_upstream_failed=True)))
        return all(status.passed for status in statuses) and ti.state not in ("skipped", "upstream_failed")

    def test_one_success_and_inactive_branches_allow_join(self):
        for states in (("success", "skipped", "skipped", "skipped"), ("skipped", "success", "skipped", "skipped"),
                       ("skipped", "skipped", "success", "skipped"), ("skipped", "skipped", "skipped", "success")):
            self.assertTrue(self.passes("join_and_smoke_test", states))

    def test_failed_or_upstream_failed_branch_blocks_join(self):
        for state in ("failed", "upstream_failed"):
            self.assertFalse(self.passes("join_and_smoke_test", ("success", state, "skipped", "skipped")))

    def test_all_skipped_do_not_allow_join(self):
        self.assertFalse(self.passes("join_and_smoke_test", ("skipped",) * 4))

    def test_provision_cannot_run_after_failed_or_skipped_join(self):
        self.assertTrue(self.passes("auto_provision_superset", ("success",)))
        for state in ("failed", "upstream_failed", "skipped"):
            self.assertFalse(self.passes("auto_provision_superset", (state,)))


class GenericOfflineLogicTest(unittest.TestCase):
    def test_generic_rule_fallback_uses_actual_columns_without_ai(self):
        records = [{"student_id": "S1", "faculty": "IT", "amount": 100.0}]
        with patch("ai_dataset_router.profile_with_gemini", side_effect=lambda cols, rows, name:
                   profile_with_rule_fallback(cols, rows, suggested_name=name)) as ai:
            result = route_dataset(records, source_name="tuition.csv")
        self.assertEqual(result.route_target, "generic_dynamic")
        self.assertIn("student_id", result.business_keys)
        self.assertIn("amount", result.metric_columns)
        ai.assert_called_once()

    def test_merge_sql_preserves_newer_only_updates_and_soft_delete_rules(self):
        sql = build_merge_sql(target_table="lakehouse.silver.fixture", source_view="fixture_view",
            business_key=["id", "period"], source_columns=["id", "period", "updated_at", "deleted"],
            source_updated_field="updated_at", delete_field="deleted")
        self.assertIn("t.id = s.id AND t.period = s.period", sql)
        self.assertIn("s.updated_at > t.updated_at", sql)
        self.assertIn("AND s.deleted = false", sql)
        self.assertNotIn("THEN DELETE", sql)

    def test_no_delete_source_does_not_invent_delete_column(self):
        sql = build_merge_sql(target_table="lakehouse.silver.fixture", source_view="fixture_view",
            business_key=["id"], source_columns=["id", "updated_at"],
            source_updated_field="updated_at", delete_field=None)
        self.assertNotIn("deleted", sql)
        self.assertIn("WHEN NOT MATCHED", sql)

    def test_superset_dataset_metadata_is_generated_without_import(self):
        result = generate_superset_dataset_yaml(decision())
        self.assertEqual(result["table_name"], "student_tuition_summary")
        self.assertEqual(result["schema"], "gold")
        self.assertIn("total_amount_paid", {m["metric_name"] for m in result["metrics"]})

    def test_dashboard_bundle_is_offline_and_deterministic(self):
        import superset_dynamic_provisioner as provisioner
        with patch.object(provisioner, "get_trino_columns", return_value=None), patch.object(
                provisioner, "provision_dynamic_dashboard") as live_import:
            first = provisioner.build_dashboard_bundle(decision())
            second = provisioner.build_dashboard_bundle(decision())
        self.assertEqual(first["dashboard_uuid"], second["dashboard_uuid"])
        self.assertEqual(first["table_name"], "student_tuition_summary")
        self.assertTrue(first["charts"])
        live_import.assert_not_called()


class KnownFileFlowGapsTest(unittest.TestCase):
    @unittest.expectedFailure
    def test_amount_paid_should_not_be_inferred_as_business_key(self):
        # Existing ID regex matches the suffix 'id' in 'paid'. Keep this finding
        # visible instead of accepting the missing numeric metric as correct.
        result = profile_with_rule_fallback(["student_id", "amount_paid"],
            [{"student_id": "S1", "amount_paid": 100.0}], suggested_name="tuition")
        self.assertNotIn("amount_paid", result.business_keys)
        self.assertIn("amount_paid", result.metric_columns)

    def test_no_gold_is_not_an_existing_supported_routing_contract(self):
        with self.assertRaises(ValidationError):
            decision(target_gold_table=None)

    def test_shared_smoke_should_raise_on_output_query_failure(self):
        with patch.object(MODULE, "_trino_rest_query", return_value=False):
            with self.assertRaises(RuntimeError):
                MODULE.smoke_test_trino(**context(route='legacy_kpi'))

    def test_no_gold_should_not_query_an_unrelated_kpi_gold_table(self):
        with patch.object(MODULE, "_trino_rest_query", return_value=True) as query:
            with self.assertRaisesRegex(RuntimeError, 'Missing required Gold'):
                MODULE.smoke_test_trino(**context(route='legacy_kpi', gold=None))
        query.assert_not_called()


class C2OutputContractTest(unittest.TestCase):
    def test_kpi_bronze_paths_cannot_escape_configured_bucket(self):
        source = (DAG_FILE.parent.parent / 'spark/spark_bronze_to_silver.py').read_text(encoding='utf-8')
        self.assertNotIn('s3a://university-lakehouse/', source)
        self.assertIn('s3a://{S3_BUCKET_NAME}/{BRONZE_PREFIX}data_extracted_', source)
        self.assertIn('s3a://{S3_BUCKET_NAME}/{BRONZE_DISCARDED_PREFIX}', source)

    def test_configured_postgres_probe(self):
        import service_preflight as preflight
        with patch.dict(os.environ, {'PG_HOST': 'sb-postgres', 'PG_PORT': '5439',
                                    'S3_ENDPOINT': 'http://sandbox-storage:9878',
                                    'NESSIE_API_URL': 'http://sb-nessie:19120/api/v1'}), \
                patch.object(preflight, '_tcp_ready') as tcp, patch.object(preflight, '_nessie_ready') as nessie:
            preflight.check_services(attempts=1)
        self.assertEqual(tcp.call_args_list[0].args, ('sb-postgres', 5439))
        self.assertEqual(tcp.call_args_list[1].args, ('sandbox-storage', 9878))
        nessie.assert_called_once_with('http://sb-nessie:19120/api/v1')

    def test_all_three_factories_use_configured_warehouse(self):
        root = DAG_FILE.parent.parent / 'spark'
        for name in ('spark_generic_dynamic_processor.py', 'spark_silver_to_gold.py', 'spark_predictive_analysis.py'):
            tree = ast.parse((root / name).read_text(encoding='utf-8'))
            function = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'get_spark_session')
            options = {}
            builder = Mock()
            builder.appName.return_value = builder
            builder.master.return_value = builder
            builder.config.side_effect = lambda key, value: (options.update({key: value}) or builder)
            builder.getOrCreate.return_value = builder
            scope = {'os': os, 'SparkSession': SimpleNamespace(builder=builder), 'SPARK_LOCAL_IP': '127.0.0.1',
                     'NESSIE_API_URL': 'http://sb-nessie:19120/api/v1', 'S3_ENDPOINT': 'http://sandbox:9878',
                     'S3_BUCKET_NAME': 'c2-private', 'S3_ACCESS_KEY': 'fixture', 'S3_SECRET_KEY': 'fixture'}
            exec(compile(ast.Module(body=[function], type_ignores=[]), name, 'exec'), scope)
            scope['get_spark_session']()
            self.assertEqual(options['spark.sql.catalog.lakehouse.warehouse'], 's3a://c2-private/iceberg-warehouse')

    def test_unknown_superset_mode_cannot_import(self):
        with patch.dict(os.environ, {'UNIVERSAL_SUPERSET_MODE': 'typo'}), \
                patch('superset_dynamic_provisioner.provision_dynamic_dashboard') as provision:
            with self.assertRaisesRegex(RuntimeError, 'SUPERSET_MODE'):
                MODULE.provision_superset_dashboard_task(**context())
            provision.assert_not_called()

    def test_metadata_mode_is_forwarded_without_live_import(self):
        with tempfile.TemporaryDirectory() as folder:
            decision_file = Path(folder) / 'decision.json'
            decision_file.write_text(decision().model_dump_json(), encoding='utf-8')
            ctx = context(route='legacy_kpi')
            ctx['ti'].xcom_pull.side_effect = None
            ctx['ti'].xcom_pull.return_value = str(decision_file)
            real_path = Path
            with patch.dict(os.environ, {'UNIVERSAL_SUPERSET_MODE': 'metadata_only',
                                        'SUPERSET_URL': 'http://sandbox-superset-disabled:8088'}), \
                    patch.object(MODULE, 'resolved_file_outputs', return_value={'gold_materialized': True}), \
                    patch.object(MODULE, 'Path', side_effect=lambda value: real_path(folder) if value == '/opt/airflow/spark/.generated_exports' else real_path(value)), \
                    patch('superset_dynamic_provisioner.provision_dynamic_dashboard', return_value={'imported': False}) as provision:
                self.assertFalse(MODULE.provision_superset_dashboard_task(**ctx)['imported'])
                self.assertIs(provision.call_args.kwargs['auto_import'], False)
                self.assertEqual(provision.call_args.kwargs['superset_url'], 'http://sandbox-superset-disabled:8088')

    def fixture(self, directory, mode='silver_only'):
        path = Path(directory) / 'decision.json'
        planned = {'target_silver_table': 'lakehouse.silver.fixture',
                   'target_gold_table': 'lakehouse.gold.fixture'}
        path.write_text(json.dumps(planned), encoding='utf-8')
        receipt = {'contract_version': 'generic_file_output_v1', 'run_id': 'c2_test',
                   'status': 'SUCCESS', 'decision_sha256': hashlib.sha256(path.read_bytes()).hexdigest(),
                   'gold_mode': mode, 'silver_table': planned['target_silver_table'],
                   'gold_table': None if mode == 'silver_only' else planned['target_gold_table'],
                   'gold_materialized': mode != 'silver_only'}
        result = Path(str(path) + '.result.json')
        result.write_text(json.dumps(receipt), encoding='utf-8')
        ctx = context()
        values = {'decision_file': str(path), 'route_target': 'generic_dynamic'}
        ctx['ti'].xcom_pull.side_effect = lambda task_ids, key: values.get(key)
        ctx.update(run_id='c2_test', dag_run=SimpleNamespace(conf={'gold_mode': mode}))
        return ctx, result, receipt

    def test_explicit_silver_only_queries_only_silver_and_does_not_provision(self):
        with tempfile.TemporaryDirectory() as folder:
            ctx, _, _ = self.fixture(folder)
            with patch.object(MODULE, '_trino_rest_query', return_value=True) as query, \
                    patch('superset_dynamic_provisioner.provision_dynamic_dashboard') as dashboard:
                MODULE.smoke_test_trino(**ctx)
                result = MODULE.provision_superset_dashboard_task(**ctx)
                self.assertEqual(result['status'], 'NOT_APPLICABLE')
                query.assert_called_once_with('SELECT * FROM lakehouse.silver.fixture LIMIT 1')
                dashboard.assert_not_called()

    def test_receipt_drift_and_missing_gold_fail_closed(self):
        for changes in ({'run_id': 'other'}, {'decision_sha256': 'bad'}, {'status': 'FAILED'},
                        {'gold_mode': 'other'}, {'gold_materialized': 0},
                        {'gold_materialized': False, 'gold_table': None}):
            with self.subTest(changes=changes), tempfile.TemporaryDirectory() as folder:
                ctx, path, receipt = self.fixture(folder, mode='auto')
                receipt.update(changes)
                path.write_text(json.dumps(receipt))
                with self.assertRaises(RuntimeError):
                    MODULE.resolved_file_outputs(ctx)

    def test_missing_generic_receipt_is_not_silver_only_success(self):
        with self.assertRaisesRegex(RuntimeError, 'receipt'):
            MODULE.resolved_file_outputs(context())

    def test_file_mode_contract_and_api_cannot_disable_gold(self):
        from universal_input_contract import validate_input
        self.assertEqual(validate_input({'input_path': 'a.csv', 'gold_mode': 'silver_only'}),
                         {'input_type': 'file'})
        with self.assertRaises(ValueError):
            validate_input({'input_path': 'a.csv', 'gold_mode': 'invalid'})
        with self.assertRaises(ValueError):
            validate_input({'input_type': 'registered_api', 'dataset_id': 'education.learning_outcomes',
                            'source_api_url': 'http://mock/data', 'gold_mode': 'silver_only'})
