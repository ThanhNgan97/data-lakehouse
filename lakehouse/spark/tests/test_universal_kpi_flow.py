"""K3 dispatch, run-bound completion and five-output smoke; no live tasks."""
import copy
import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from airflow.exceptions import AirflowException
from airflow.utils.trigger_rule import TriggerRule
from dbt_gold_contract import KPI_OUTPUTS

spec=importlib.util.spec_from_file_location("universal_kpi_under_test", Path(__file__).resolve().parents[2]/"dags/universal_lakehouse_pipeline.py")
m=importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)


def context():
    ti=Mock()
    ti.xcom_pull.side_effect=lambda task_ids,key: "kpi_flow.ingest_bronze" if task_ids=="branch_router" else None
    return dict(ti=ti,run_id="manual-kpi",dag_run=SimpleNamespace(conf={"input_path":"staging/kpi.pdf"}))


def receipt():
    return dict(dataset_id="kpi.cusc",run_id=m.UNIVERSAL_DAG_ID+"::manual-kpi",status="PUBLISHED",target_ref="main",published_hash="h",gold_tables=["lakehouse.gold."+n for n in KPI_OUTPUTS])


class UniversalKpiTest(unittest.TestCase):
    def test_only_inner_kpi_chain_changes(self):
        names=["ingest_bronze","bronze_to_silver","dbt_prepare_gold","dbt_process_gold","dbt_validate_gold","dbt_publish_gold"]
        for left,right in zip(names,names[1:]):
            task=m.dag.get_task("kpi_flow."+left)
            self.assertEqual(task.downstream_task_ids,{"kpi_flow."+right})
            self.assertEqual(task.trigger_rule,TriggerRule.ALL_SUCCESS)
        self.assertEqual(m.dag.get_task("kpi_flow.dbt_publish_gold").downstream_task_ids,{"join_and_smoke_test"})
        self.assertNotIn("kpi_flow.predictive_analysis",m.dag.task_ids)

    def test_dispatch_has_namespaced_run_id_and_main_opt_in(self):
        result=SimpleNamespace(returncode=0,stdout=json.dumps(receipt()),stderr="")
        with patch.dict(os.environ,{"GOLD_TARGET_REF":"main"}),patch.object(m.subprocess,"run",return_value=result) as run:
            self.assertEqual(m.run_kpi_command("publish",**context()),receipt())
            args=run.call_args.args[0]
            self.assertIn(m.UNIVERSAL_DAG_ID+"::manual-kpi",args)
            self.assertEqual(args[-2:],["--mode","universal"])

    def test_unselected_or_failed_phase_cannot_succeed(self):
        ctx=context();ctx['ti'].xcom_pull.return_value=None;ctx['ti'].xcom_pull.side_effect=None
        with patch.object(m.subprocess,"run") as run,self.assertRaises(AirflowException):m.run_kpi_command("build",**ctx)
        run.assert_not_called()
        with patch.object(m.subprocess,"run",return_value=SimpleNamespace(returncode=1,stdout="",stderr="test failure")),self.assertRaises(AirflowException):m.run_kpi_command("build",**context())

    def test_wrong_run_or_partial_completion_refused(self):
        for mutation in ('run','tables'):
            data=receipt()
            if mutation=='run':data['run_id']='other'
            else:data['gold_tables'].pop()
            with patch.dict(os.environ,{"GOLD_TARGET_REF":"main"}),patch.object(m.subprocess,"run",return_value=SimpleNamespace(returncode=0,stdout=json.dumps(data),stderr="")),self.assertRaises(AirflowException):m.run_kpi_command("complete",**context())

    def test_smoke_queries_all_five_and_stops_on_failure(self):
        for failing in (None,'kpi_du_doan_tuong_lai'):
            ctx=context()
            with patch.object(m,'resolved_file_outputs',return_value=dict(silver_table='lakehouse.silver.kpi_cusc_master',gold_table='lakehouse.gold.kpi_tong_hop_don_vi',gold_materialized=True)),patch.object(m,'completed_kpi_result',return_value=receipt()),patch.object(m,'_trino_rest_query',side_effect=lambda sql:failing is None or failing not in sql) as query:
                if failing:
                    with self.assertRaises(RuntimeError):m.smoke_test_trino(**ctx)
                else:
                    result=m.smoke_test_trino(**ctx)
                    self.assertTrue(result['smoke_passed'])
                    self.assertEqual(query.call_count,6)
                self.assertTrue(any('kpi_du_doan_tuong_lai' in c.args[0] for c in query.call_args_list))

    def test_dashboard_and_completion_require_matching_run_receipt(self):
        with patch.object(m,'run_kpi_command',return_value=receipt()),self.assertRaises(AirflowException):m.completed_kpi_result(context())
        with patch.object(m,'completed_kpi_result',return_value=receipt()),self.assertRaises(AirflowException):m.provision_superset_dashboard_task(**context())
