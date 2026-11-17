"""Universal routing/graph tests; never invoke live business tasks."""
import importlib.util
import ast
import json
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch

from airflow.exceptions import AirflowException
from airflow.utils.trigger_rule import TriggerRule
from api_dataset_registry import get_dataset_config
from universal_input_contract import validate_input
from api_run_receipt import source_hash


PATH = Path(__file__).resolve().parents[2] / "dags/universal_lakehouse_pipeline.py"
SPEC = importlib.util.spec_from_file_location("universal_api_flow_under_test", PATH)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)
API_CONF = {"input_type": "registered_api", "dataset_id": "education.learning_outcomes",
            "source_api_url": "http://mock/api/learning", "source_api_key": "test-only-secret"}


def context(conf=None, run_id="manual-one"):
    return {"dag_run": SimpleNamespace(conf=dict(API_CONF if conf is None else conf)), "run_id": run_id}


class UniversalInputTest(unittest.TestCase):
    def test_explicit_api_routes_through_profiler_without_ai(self):
        ctx = context()
        ctx['ti'] = Mock()
        envelope = MODULE.run_ai_semantic_profiling(**ctx)
        self.assertEqual(envelope, {"input_type": "registered_api", "dataset_id": API_CONF["dataset_id"]})
        values = {'route_target': 'registered_api', 'registered_dataset_id': API_CONF['dataset_id']}
        ctx['ti'].xcom_pull.side_effect = lambda task_ids, key: values.get(key)
        self.assertEqual(MODULE.determine_branch(**ctx), 'api_flow.api_preflight')

    def test_legacy_file_inputs_keep_file_route(self):
        for conf in ({}, {"input_path": "staging/file.csv"},
                     {"context_id": "ctx", "airbyte_job_id": 10}):
            with self.subTest(conf=conf):
                self.assertEqual(validate_input(conf), {'input_type': 'file'})

    def test_invalid_api_does_not_fall_back_to_file(self):
        changes = [{"dataset_id": "unknown"}, {"source_api_url": ""},
                   {"source_api_url": "file:///tmp/x"}, {"source_api_url": "http://user:pass@mock/a"},
                   {"source_api_url": "http://mock:99999/a"}, {"source_api_key": "secret\r\nheader"},
                   {"input_path": "staging/x.json"}, {"context_id": "ctx"}]
        for change in changes:
            with self.subTest(change=change), self.assertRaises(ValueError):
                validate_input(dict(API_CONF, **change))
        for field in ("dataset_id", "source_api_url"):
            conf = dict(API_CONF)
            conf.pop(field)
            with self.assertRaises(ValueError): validate_input(conf)

    def test_api_fields_without_discriminator_are_rejected(self):
        conf = dict(API_CONF)
        conf.pop("input_type")
        with self.assertRaises(ValueError): validate_input(conf)

    def test_api_does_not_enter_profiler(self):
        ctx = context()
        ctx['ti'] = Mock()
        with patch.object(MODULE, "_get_s3_client") as storage, patch('ai_dataset_router.route_from_file_path') as ai:
            MODULE.run_ai_semantic_profiling(**ctx)
        storage.assert_not_called()
        ai.assert_not_called()
        self.assertNotIn('test-only-secret', str(ctx['ti'].xcom_push.call_args_list))

    def test_file_matching_registered_schema_cannot_read_latest_batch(self):
        ti = Mock()
        ti.xcom_pull.side_effect = ["registered_api", "/tmp/input.json"]
        with self.assertRaisesRegex(AirflowException, "No latest batch"):
            MODULE.determine_branch(ti=ti)

    def test_file_branch_targets_unchanged(self):
        for route, path, target in [("legacy_kpi", "x.pdf", "kpi_flow.ingest_bronze"),
                ("legacy_kpi", "x.csv", "generic_flow.process_dynamic_silver_gold"),
                ("generic_dynamic", "x.csv", "generic_flow.process_dynamic_silver_gold"),
                ("relational_context", "x.parquet", "relational_flow.process_relational_context")]:
            ti = Mock()
            ti.xcom_pull.side_effect = [route, path]
            self.assertEqual(MODULE.determine_branch(ti=ti), target)


class UniversalApiExecutionTest(unittest.TestCase):
    def test_shared_tasks_reuse_api_dashboard_for_updated_and_no_change(self):
        for status in ('UPDATED', 'NO_CHANGE'):
            ctx = context()
            result = {'dataset_id': API_CONF['dataset_id'], 'status': status,
                      'published_by_this_run': status == 'UPDATED',
                      'dashboard_slug': 'ctu-ioc-learning-outcomes'}
            ctx['ti'] = Mock()
            ctx['ti'].xcom_pull.return_value = dict(result, smoke_passed=True)
            with patch.object(MODULE, 'completed_api_result', return_value=result), \
                    patch('api_dataset_orchestration.command_trino_smoke_test') as smoke, \
                    patch('superset_dynamic_provisioner.provision_dynamic_dashboard') as generic:
                self.assertEqual(MODULE.smoke_test_trino(**ctx), dict(result, smoke_passed=True))
                dashboard = MODULE.provision_superset_dashboard_task(**ctx)
                self.assertEqual(dashboard['dashboard_action'], 'USE_EXISTING')
                self.assertFalse(dashboard['imported'])
                smoke.assert_called_once()
                generic.assert_not_called()

    def test_shared_smoke_failure_blocks_dashboard_result(self):
        ctx = context()
        ctx['ti'] = Mock()
        ctx['ti'].xcom_pull.return_value = None
        result = {'status': 'NO_CHANGE'}
        with patch.object(MODULE, 'completed_api_result', return_value=result), \
                patch('api_dataset_orchestration.command_trino_smoke_test', side_effect=RuntimeError('unavailable')):
            with self.assertRaises(RuntimeError):
                MODULE.smoke_test_trino(**ctx)
            with self.assertRaises(AirflowException):
                MODULE.provision_superset_dashboard_task(**ctx)

    def test_completion_context_cannot_be_missing_or_replaced(self):
        ctx = context()
        ctx['ti'] = Mock()
        ctx['ti'].xcom_pull.return_value = {'status': 'wrong'}
        with patch.object(MODULE, 'complete_api_flow', return_value={'status': 'UPDATED'}):
            with self.assertRaises(AirflowException):
                MODULE.completed_api_result(ctx)

    def receipt(self, status="COMMITTED"):
        return {"status": status, "source_sha256": source_hash(API_CONF["source_api_url"])}

    def test_commands_use_argv_and_no_credential_in_arguments(self):
        with patch.object(MODULE.subprocess, "run", return_value=SimpleNamespace(returncode=0)) as run, patch.dict(os.environ, {"CTU_IOC_API_KEY": "old", "MOCK_API_KEY": "old"}):
            MODULE.run_api_command("ingest-bronze", **context())
        args = run.call_args.args[0]
        self.assertNotIn("test-only-secret", " ".join(args))
        self.assertIn("universal_lakehouse_pipeline::manual-one", args)
        self.assertEqual(run.call_args.kwargs["env"]["SOURCE_API_KEY"], "test-only-secret")
        self.assertNotIn("MOCK_API_KEY", run.call_args.kwargs["env"])
        self.assertFalse(run.call_args.kwargs.get("shell", False))

    def test_failed_command_cannot_succeed(self):
        with patch.object(MODULE.subprocess, "run", return_value=SimpleNamespace(returncode=1)), self.assertRaises(AirflowException):
            MODULE.run_api_command("process-gold", **context())

    def test_no_change_and_committed_choose_different_paths(self):
        for status, target in [("COMMITTED", "api_flow.validate_bronze"), ("NO_CHANGE", "api_flow.no_change")]:
            with patch("api_run_receipt.ApiRunReceiptStore") as store:
                store.return_value.load.return_value = self.receipt(status)
                self.assertEqual(MODULE.choose_ingestion_result(**context()), target)

    def test_missing_started_or_changed_source_receipt_is_not_no_change(self):
        with patch("api_run_receipt.ApiRunReceiptStore") as store:
            for receipt in (self.receipt("STARTED"), dict(self.receipt(), source_sha256="wrong")):
                store.return_value.load.return_value = receipt
                with self.assertRaises(AirflowException): MODULE.choose_ingestion_result(**context())
            store.return_value.load.side_effect = RuntimeError("missing")
            with self.assertRaises(RuntimeError): MODULE.choose_ingestion_result(**context())

    def test_no_change_does_not_publish_or_load_gold(self):
        with patch("api_run_receipt.ApiRunReceiptStore") as store, patch("dbt_gold_runtime.load") as load:
            store.return_value.load.return_value = self.receipt("NO_CHANGE")
            result = MODULE.complete_api_flow(**context())
        self.assertFalse(result["published_by_this_run"])
        self.assertEqual(result["status"], "NO_CHANGE")
        load.assert_not_called()

    def test_updated_completion_requires_published_state(self):
        with patch("api_run_receipt.ApiRunReceiptStore") as store, patch("dbt_gold_runtime.load") as load:
            store.return_value.load.return_value = self.receipt()
            load.return_value = {"phase": "validated"}
            with self.assertRaises(AirflowException): MODULE.complete_api_flow(**context())
            load.return_value = {"phase": "published"}
            result = MODULE.complete_api_flow(**context())
        self.assertTrue(result["published_by_this_run"])
        self.assertEqual(result["dashboard_slug"], "ctu-ioc-learning-outcomes")


class UniversalApiGraphTest(unittest.TestCase):
    def test_api_chain_contains_all_commands_and_receipt_branch(self):
        dag = MODULE.dag
        self.assertNotIn('validate_input', dag.task_ids)
        self.assertNotIn('input_router', dag.task_ids)
        self.assertEqual({t.task_id for t in dag.roots}, {'ai_semantic_profiler'})
        self.assertEqual(dag.get_task('ai_semantic_profiler').downstream_task_ids, {'branch_router'})
        self.assertIn('api_flow.api_preflight', dag.get_task('branch_router').downstream_task_ids)
        self.assertEqual(dag.get_task("api_flow.ingest_bronze").downstream_task_ids,
                         {"api_flow.check_ingestion_result"})
        self.assertEqual(dag.get_task("api_flow.check_ingestion_result").downstream_task_ids,
                         {"api_flow.validate_bronze", "api_flow.no_change"})
        for left, right in zip(MODULE.API_COMMANDS[2:], MODULE.API_COMMANDS[3:]):
            task = dag.get_task("api_flow." + MODULE.api_task_id(left))
            self.assertEqual(task.downstream_task_ids, {"api_flow." + MODULE.api_task_id(right)})

    def test_api_joins_common_smoke_and_dashboard(self):
        dag = MODULE.dag
        self.assertEqual(dag.get_task("join_and_smoke_test").upstream_task_ids,
            {"kpi_flow.dbt_publish_gold", "generic_flow.process_dynamic_silver_gold",
             "relational_flow.process_relational_context", "api_flow.complete"})
        self.assertEqual(dag.get_task("auto_provision_superset").upstream_task_ids, {"join_and_smoke_test"})
        final = dag.get_task("api_flow.complete")
        self.assertEqual(final.trigger_rule, TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
        self.assertEqual(final.upstream_task_ids, {"api_flow.no_change", "api_flow.dbt_publish_gold"})
        self.assertEqual(final.downstream_task_ids, {'join_and_smoke_test'})
        self.assertNotIn('api_flow.trino_smoke_test', dag.task_ids)

    def test_legacy_branches_keep_original_chains_and_rules(self):
        dag = MODULE.dag
        chain = ["ingest_bronze", "bronze_to_silver", "dbt_prepare_gold", "dbt_process_gold", "dbt_validate_gold", "dbt_publish_gold"]
        for left, right in zip(chain, chain[1:]):
            self.assertEqual(dag.get_task("kpi_flow." + left).downstream_task_ids, {"kpi_flow." + right})
        self.assertEqual(dag.get_task("join_and_smoke_test").trigger_rule,
                         TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
        self.assertEqual(dag.get_task("auto_provision_superset").trigger_rule, TriggerRule.ALL_SUCCESS)
        for command in MODULE.API_COMMANDS:
            task = dag.get_task("api_flow." + MODULE.api_task_id(command))
            self.assertEqual(task.trigger_rule, TriggerRule.ALL_SUCCESS)
            self.assertFalse(task.do_xcom_push)

    def test_dbt_task_ids_preserve_dispatched_commands(self):
        gold_commands = ['prepare-gold', 'process-gold', 'validate-gold', 'publish-gold']
        gold_tasks = ['dbt_prepare_gold', 'dbt_process_gold', 'dbt_validate_gold', 'dbt_publish_gold']
        for command, name in zip(gold_commands, gold_tasks):
            task = MODULE.dag.get_task('api_flow.' + name)
            self.assertEqual(task.op_kwargs, {'command': command})
            self.assertNotIn('api_flow.' + command.replace('-', '_'), MODULE.dag.task_ids)
        self.assertEqual({t for t in MODULE.dag.task_ids if '.dbt_' in t},
                         {group + '.' + name for group in ('api_flow', 'kpi_flow') for name in gold_tasks})


class SandboxConfigurationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        root = Path(__file__).resolve().parents[3]
        path = Path(os.environ.get("UNIVERSAL_SANDBOX_SCRIPT", root / "scripts/verify_universal_api_sandbox.py"))
        spec = importlib.util.spec_from_file_location("sandbox_tool_under_test", path)
        cls.tool = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.tool)
        import yaml
        compose_path = Path(os.environ.get("UNIVERSAL_SANDBOX_COMPOSE", root / "docker-compose.universal-api-sandbox.yml"))
        cls.compose = yaml.safe_load(compose_path.read_text(encoding="utf-8"))

    def plan(self):
        project, bucket = self.tool.identities("0123456789")
        return {"version": 1, "tag": "0123456789", "project": project, "bucket": bucket,
                "production_bucket": "university-lakehouse", "storage_network": "lakehouse-network",
                "s3_endpoint": "http://demo-ozone-s3g:9878",
                "production_nessie_url": "http://demo-nessie:19120/api/v1",
                "fixture_rows": {"learning_outcomes": 30, "teaching_progress": 30}, "code_sha256": {}}

    def test_plan_rejects_shared_bucket_identity_and_oversized_workload(self):
        plan = self.plan()
        self.tool.validate_plan(plan, Path("/sandbox/0123456789"))
        for change in ({"production_bucket": plan["bucket"]}, {"project": "newdirection"},
                       {"s3_endpoint": "http://localhost:9878"},
                       {"fixture_rows": {"learning_outcomes": 1000000, "teaching_progress": 30}}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.tool.validate_plan(dict(plan, **change), Path("/sandbox/0123456789"))

    def test_default_command_only_prepares(self):
        with patch("sys.argv", ["sandbox-tool"]), patch.object(self.tool, "prepare") as prepare, patch.object(self.tool, "run_host") as run:
            self.tool.main()
        prepare.assert_called_once()
        run.assert_not_called()

    def test_compose_is_independent_without_host_ports_or_application_db(self):
        services = self.compose["services"]
        self.assertEqual(set(services), self.tool.SERVICES)
        self.assertNotIn("volumes", self.compose)  # No shared named Docker volumes.
        for service in services.values():
            self.assertNotIn("ports", service)
            self.assertNotIn("container_name", service)
            self.assertNotIn("env_file", service)
            self.assertEqual(service["pull_policy"], "never")
        self.assertEqual(services["sb-nessie"]["environment"]["NESSIE_VERSION_STORE_TYPE"], "IN_MEMORY")
        runner = services["sb-runner"]["environment"]
        self.assertEqual(runner["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"], "sqlite:////sandbox/airflow/airflow.db")
        self.assertEqual(runner["DBT_GOLD_WORKER_URL"], "http://sb-worker:8080")
        self.assertEqual(runner["NESSIE_API_URL"], "http://sb-nessie:19120/api/v1")
        self.assertEqual(runner["PG_HOST"], "sandbox-postgres-disabled")
        # Airflow's inherited entrypoint rejects a bare `sleep` command.
        self.assertEqual(services["sb-runner"]["command"], ["bash", "-c", "exec sleep infinity"])
        mounts = services["sb-trino"]["volumes"]
        self.assertIn("${SANDBOX_DIR:?Prepare first}/catalog:/etc/trino/catalog", mounts)
        self.assertIn("./lakehouse/trino/config.properties:/etc/trino/config.properties:ro", mounts)

    def test_inside_guard_refuses_application_endpoints_before_io(self):
        plan = self.plan()
        env = {"SANDBOX_TAG": plan["tag"], "SANDBOX_PROJECT": plan["project"],
               "S3_BUCKET_NAME": plan["bucket"], "S3_ENDPOINT": plan["s3_endpoint"],
               "NESSIE_API_URL": "http://sb-nessie:19120/api/v1", "GOLD_TARGET_REF": "main",
               "TRINO_HTTP_URL": "http://sb-trino:8080", "DBT_GOLD_WORKER_URL": "http://sb-worker:8080",
               "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "sqlite:////sandbox/airflow/airflow.db",
               "PG_HOST": "sandbox-postgres-disabled"}
        with patch.object(self.tool, "Path") as path:
            path.return_value.read_text.return_value = json.dumps(plan)
            with patch.dict(os.environ, env, clear=True):
                self.assertEqual(self.tool.inside_environment()["bucket"], plan["bucket"])
            for key, value in [("S3_BUCKET_NAME", plan["production_bucket"]),
                    ("NESSIE_API_URL", "http://demo-nessie:19120/api/v1"),
                    ("DBT_GOLD_WORKER_URL", "http://dbt-worker:8080"),
                    ("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "postgresql://postgres/airflow_db")]:
                with self.subTest(key=key), patch.dict(os.environ, dict(env, **{key: value}), clear=True), self.assertRaises(RuntimeError):
                    self.tool.inside_environment()

    def test_spark_factory_uses_configured_bucket_without_starting_spark(self):
        source = Path(__file__).resolve().parents[1] / "spark_bronze_to_silver.py"
        tree = ast.parse(source.read_text(encoding="utf-8"))
        function = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "get_spark_session")
        class Builder:
            def __init__(self): self.options = {}
            def appName(self, value): return self
            def config(self, key, value): self.options[key] = value; return self
            def getOrCreate(self): return self
        builder = Builder()
        namespace = {"SparkSession": SimpleNamespace(builder=builder), "SPARK_LOCAL_IP": "127.0.0.1",
                     "NESSIE_API_URL": "http://sb-nessie:19120/api/v1", "S3_ENDPOINT": "http://s3g:9878",
                     "S3_ACCESS_KEY": "fixture", "S3_SECRET_KEY": "fixture", "S3_BUCKET_NAME": self.plan()["bucket"]}
        exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), "exec"), namespace)
        result = namespace["get_spark_session"]()
        self.assertEqual(result.options["spark.sql.catalog.lakehouse.warehouse"],
                         "s3a://" + self.plan()["bucket"] + "/iceberg-warehouse")

    def test_cleanup_refuses_foreign_service_labels(self):
        foreign = [{"Config": {"Labels": {"com.docker.compose.project": self.plan()["project"],
                                          "com.docker.compose.service": "application-service"}}}]
        with patch.object(self.tool, "command", side_effect=["container-id", json.dumps(foreign)]), self.assertRaises(RuntimeError):
            self.tool.owned_containers(self.plan())

    def test_exited_runner_stops_before_initialization(self):
        dead = {"Id": "fixture-id", "Config": {"Labels": {"com.docker.compose.service": "sb-runner"}},
                "State": {"Status": "exited"}}
        with patch.object(self.tool, "owned_containers", return_value=[dead]), patch.object(self.tool.subprocess, "run", return_value=SimpleNamespace(stdout=b"invalid choice: sleep", stderr=b"")), patch.object(self.tool, "command") as command:
            folder = MagicMock()
            with self.assertRaisesRegex(RuntimeError, "runner exited before initialization"):
                self.tool.wait_runner(self.plan(), folder, {})
            command.assert_not_called()

    def test_running_runner_requires_completed_entrypoint_probe(self):
        running = {"Id": "fixture-id", "Config": {"Labels": {"com.docker.compose.service": "sb-runner"}},
                   "State": {"Status": "running"}}
        with patch.object(self.tool, "owned_containers", return_value=[running]), patch.object(self.tool, "command") as command:
            self.tool.wait_runner(self.plan(), Mock(), {})
        command.assert_called_once()
        self.assertIn("/proc/1/task/1/children", command.call_args.args[0][-1])

    def test_catalog_probe_refuses_readonly_or_unowned_mount_before_write(self):
        for writable, source in [(False, "/host/.runtime/universal-api/sandbox/0123456789/catalog"),
                                 (True, "/host/lakehouse/trino/catalog")]:
            trino = {"Config": {"Labels": {"com.docker.compose.service": "sb-trino"}},
                     "Mounts": [{"Destination": "/etc/trino/catalog", "Source": source, "RW": writable}]}
            with self.subTest(writable=writable, source=source), patch.object(self.tool, "owned_containers", return_value=[trino]), patch.object(self.tool, "command") as command:
                with self.assertRaisesRegex(RuntimeError, "owned sandbox directory"):
                    self.tool.catalog_store_preflight(self.plan(), {})
                command.assert_not_called()

    def test_catalog_probe_only_writes_owned_non_catalog_temp_file(self):
        trino = {"Config": {"Labels": {"com.docker.compose.service": "sb-trino"}},
                 "Mounts": [{"Destination": "/etc/trino/catalog", "RW": True,
                             "Source": "/host/.runtime/universal-api/sandbox/0123456789/catalog"}]}
        with patch.object(self.tool, "owned_containers", return_value=[trino]), patch.object(self.tool, "command") as command:
            self.tool.catalog_store_preflight(self.plan(), {})
        argv = command.call_args.args[0]
        self.assertEqual(argv[-3:-1], ["sh", "-c"])
        self.assertIn(".sandbox-writecheck-0123456789", argv[-1])
        self.assertNotIn(".properties", argv[-1])


class KpiApiFlowTest(unittest.TestCase):
    def test_kpi_explicit_api_routes_to_api_flow(self):
        ctx=context(dict(input_type="registered_api",dataset_id="kpi.cusc",source_api_url="http://sb-mock:8000/api/v1/kpi/cusc"))
        ctx['ti']=Mock()
        values={'route_target':'registered_api','registered_dataset_id':'kpi.cusc'}
        ctx['ti'].xcom_pull.side_effect=lambda task_ids,key:values.get(key)
        self.assertEqual(MODULE.determine_branch(**ctx),'api_flow.api_preflight')
        with patch('kpi_api_scope.require_api_scope',side_effect=RuntimeError('outside')),patch.object(MODULE.subprocess,'run') as run,self.assertRaises(RuntimeError):MODULE.run_api_command('ingest-bronze',**ctx)
        run.assert_not_called()

    def test_kpi_updated_completion_requires_publication_and_no_dashboard_claim(self):
        config=get_dataset_config('kpi.cusc')
        receipt={'status':'COMMITTED'}
        with patch.object(MODULE,'_api_receipt',return_value=(config,'universal_lakehouse_pipeline::run',receipt)),patch('dbt_gold_runtime.load',return_value={'phase':'published'}) as load,patch('kpi_api_scope.require_api_scope',return_value={'mode':'api_sandbox'}):
            result=MODULE.complete_api_flow(**context())
            self.assertEqual(result['dashboard_status'],'NOT_CONFIGURED')
            self.assertIsNone(result['dashboard_slug'])
            load.assert_called_once_with(config,'universal_lakehouse_pipeline::run',kpi_mode='api_sandbox')
        with patch.object(MODULE,'_api_receipt',return_value=(config,'run',receipt)),patch('dbt_gold_runtime.load',return_value={'phase':'built'}),patch('kpi_api_scope.require_api_scope',return_value={'mode':'api_sandbox'}),self.assertRaises(AirflowException):MODULE.complete_api_flow(**context())

    def test_kpi_no_change_never_loads_or_republishes_gold(self):
        config=get_dataset_config('kpi.cusc')
        with patch.object(MODULE,'_api_receipt',return_value=(config,'run',{'status':'NO_CHANGE'})),patch('dbt_gold_runtime.load') as load:
            result=MODULE.complete_api_flow(**context())
            self.assertEqual(result['status'],'NO_CHANGE')
            self.assertFalse(result['published_by_this_run']);load.assert_not_called()


class KpiApplicationDashboardTest(unittest.TestCase):
    def test_api_ownership_blocks_document_route_before_ingestion(self):
        ctx=context({'input_path':'staging/kpi.pdf'});ctx['ti']=Mock()
        ctx['ti'].xcom_pull.side_effect=lambda task_ids,key:{'route_target':'legacy_kpi','input_path':'staging/kpi.pdf'}.get(key)
        with patch('kpi_api_scope.document_writes_blocked',return_value=True),self.assertRaises(AirflowException):MODULE.determine_branch(**ctx)

    def test_application_provision_requires_matching_shared_smoke(self):
        result={'dataset_id':'kpi.cusc','status':'UPDATED','dashboard_slug':None}
        ctx=context();ctx['ti']=Mock();ctx['ti'].xcom_pull.return_value={}
        with patch.object(MODULE,'completed_api_result',return_value=result),patch('superset_kpi_api.provision') as provision,self.assertRaises(AirflowException):MODULE.provision_superset_dashboard_task(**ctx)
        provision.assert_not_called()
        ctx['ti'].xcom_pull.return_value=dict(result,smoke_passed=True)
        with patch.object(MODULE,'completed_api_result',return_value=result),patch('kpi_api_scope.require_api_scope',return_value={'mode':'api_main'}),patch('superset_kpi_api.provision',return_value={'dashboard_slug':'kpi-cusc-api','imported':True,'dashboard_verified':True}) as provision:
            final=MODULE.provision_superset_dashboard_task(**ctx)
            self.assertTrue(final['dashboard_verified']);provision.assert_called_once()
