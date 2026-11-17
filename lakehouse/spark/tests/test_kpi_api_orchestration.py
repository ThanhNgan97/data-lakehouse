"""Scope, API lifecycle and completion isolation; no live network/storage."""
import io
import json
import os
from types import SimpleNamespace
from unittest.mock import Mock, patch
import unittest
import kpi_api_scope as scope
import api_dataset_orchestration as runner
from api_dataset_registry import get_dataset_config
from kpi_gold_orchestration import validate_target

CONFIG=get_dataset_config("kpi.cusc")


def owned():
    tag="0123456789"
    plan=dict(tag=tag,project="lakehouse_universal_sandbox_"+tag,bucket="universal-api-sandbox-"+tag,
        suite="api",api_kpi=True,production_bucket="university-lakehouse",s3_endpoint="http://demo-ozone-s3g:9878")
    env=dict(SANDBOX_TAG=tag,SANDBOX_PROJECT=plan['project'],S3_BUCKET_NAME=plan['bucket'],
        S3_ENDPOINT=plan['s3_endpoint'],NESSIE_API_URL="http://sb-nessie:19120/api/v1",GOLD_TARGET_REF="main",
        DBT_GOLD_WORKER_URL="http://sb-worker:8080",TRINO_HTTP_URL="http://sb-trino:8080")
    path=Mock();path.is_file.return_value=True;path.read_text.return_value=json.dumps(plan)
    client=Mock();client.get_object.return_value={'Body':io.BytesIO(json.dumps(dict(project=plan['project'],tag=tag)).encode())}
    return plan,env,path,client


class ApiKpiScopeTest(unittest.TestCase):
    def test_owned_scope_accepted(self):
        plan,env,path,client=owned()
        with patch.dict(os.environ,env),patch.object(scope,'PLAN_PATH',path):
            self.assertEqual(scope.require_api_scope(client)['bucket'],plan['bucket'])
        client.get_object.assert_called_once_with(Bucket=plan['bucket'],Key='orchestration/sandbox-owner.json')

    def test_application_endpoints_and_bucket_rejected_before_s3(self):
        for key,value in [('NESSIE_API_URL','http://demo-nessie:19120/api/v1'),('S3_BUCKET_NAME','university-lakehouse'),('DBT_GOLD_WORKER_URL','http://dbt-worker:8080'),('GOLD_TARGET_REF','other')]:
            plan,env,path,client=owned();env[key]=value
            with patch.dict(os.environ,env),patch.object(scope,'PLAN_PATH',path),self.assertRaises(RuntimeError):scope.require_api_scope(client)
            client.get_object.assert_not_called()

    def test_missing_plan_wrong_suite_and_wrong_remote_owner_refused(self):
        plan,env,path,client=owned();path.is_file.return_value=False
        with patch.object(scope,'PLAN_PATH',path),self.assertRaises(RuntimeError):scope.require_api_scope(client)
        plan,env,path,client=owned();plan['suite']='files';path.read_text.return_value=json.dumps(plan)
        with patch.dict(os.environ,env),patch.object(scope,'PLAN_PATH',path),self.assertRaises(RuntimeError):scope.require_api_scope(client)
        plan,env,path,client=owned();client.get_object.return_value={'Body':io.BytesIO(b'{}')}
        with patch.dict(os.environ,env),patch.object(scope,'PLAN_PATH',path),self.assertRaises(RuntimeError):scope.require_api_scope(client)

    def test_preflight_and_ingestion_stop_before_fetch_or_spark(self):
        with patch('kpi_api_scope.require_api_scope',side_effect=RuntimeError('not owned')),patch.object(runner,'fetch_incremental_payload') as fetch,patch.object(runner,'get_spark_session') as spark:
            for command in (runner.command_api_preflight,runner.command_ingest_bronze,runner.command_process_silver,runner.command_prepare_gold):
                with self.assertRaises(RuntimeError):command(CONFIG,'run')
            fetch.assert_not_called();spark.assert_not_called()

    def test_gold_api_mode_requires_scope_and_namespaced_run(self):
        with patch.dict(os.environ,{'KPI_GOLD_MODE':'api_sandbox'}),patch('kpi_api_scope.require_api_scope',return_value={"mode":"api_sandbox"}) as guard:
            validate_target('main','universal_lakehouse_pipeline::run');guard.assert_called_once()
            with self.assertRaises(ValueError):validate_target('main','unscoped-run')
        with patch.dict(os.environ,{'KPI_GOLD_MODE':'api_sandbox'}),patch('kpi_api_scope.require_api_scope',side_effect=RuntimeError('outside')),self.assertRaises(RuntimeError):validate_target('main','universal_lakehouse_pipeline::run')


class BronzeSilverMetadataIntegrationTest(unittest.TestCase):
    def test_real_bronze_producer_metadata_passes_kpi_dq(self):
        from datetime import datetime
        from pyspark.sql import SparkSession
        from api_ingestion import _prepare_rows, validate_contract
        import spark_kpi_to_silver as silver
        schema=json.loads(CONFIG.json_schema_path.read_text(encoding='utf-8'))
        props=schema['properties']['data']['items']['properties']
        record={name:None if isinstance(rule.get('type'),list) else 'synthetic' for name,rule in props.items()}
        record.update(record_id='metadata-contract-test',ma_chi_tieu='VP-API-01',nhom_don_vi='VP',
            quy_danh_gia='Q1/2026',ket_qua_he_thong=props['ket_qua_he_thong']['enum'][0],
            updated_at='2026-11-03T00:00:00Z',is_deleted=False)
        payload=dict(source_system='ctu_ioc',dataset='kpi.cusc',schema_version='1.0-demo',
            generated_at='2026-11-03T00:00:00Z',data_as_of='2026-11-03T00:00:00Z',data=[record],
            pagination=dict(returned_records=1,has_more=False,next_cursor=None))
        validate_contract(payload,CONFIG)
        rows=_prepare_rows(payload,CONFIG,ingestion_mode='incremental',batch_id='metadata_batch',ingested_at=datetime(2026,11,3))
        self.assertEqual(rows[0]['_source_type'],'API')
        spark=SparkSession.builder.master('local[2]').appName('api-kpi-bronze-silver-contract').config('spark.sql.shuffle.partitions','1').getOrCreate()
        spark.sparkContext.setLogLevel('ERROR')
        try:
            mapped=silver.map_source_to_canonical(spark.createDataFrame(rows,silver.build_silver_input_schema()))
            valid,rejected=silver.split_dq(mapped)
            self.assertEqual(valid.count(),1);self.assertEqual(rejected.count(),0)
            self.assertIsNone(valid.first()['muc_dat_numeric'])
            rows[0]['_source_type']='database'
            bad=silver.map_source_to_canonical(spark.createDataFrame(rows,silver.build_silver_input_schema()))
            valid,rejected=silver.split_dq(bad)
            self.assertEqual(valid.count(),0)
            self.assertIn('INVALID_SOURCE_IDENTITY',rejected.first()['rejection_reason'])
        finally:
            spark.stop()


class ApplicationKpiPolicyTest(unittest.TestCase):
    def test_disabled_application_stops_before_owner_or_schema_access(self):
        with patch.dict(os.environ,{'KPI_API_ENABLED':'false','KPI_SOURCE_OWNER':'api'}),patch.object(scope,'inspect_api_silver') as schema:
            with self.assertRaises(RuntimeError):scope.require_application_scope(Mock())
            schema.assert_not_called()

    def test_application_requires_pins_owner_and_compatible_schema(self):
        env={'KPI_API_ENABLED':'true','KPI_SOURCE_OWNER':'api','GOLD_TARGET_REF':'main',
            'S3_BUCKET_NAME':'app','KPI_API_BUCKET':'app','NESSIE_API_URL':'http://nessie:19120/api/v1','KPI_API_NESSIE_URL':'http://nessie:19120/api/v1',
            'DBT_GOLD_WORKER_URL':'http://worker:8080','KPI_API_WORKER_URL':'http://worker:8080','TRINO_HTTP_URL':'http://trino:8080','KPI_API_TRINO_URL':'http://trino:8080'}
        client=Mock();client.get_object.return_value={'Body':io.BytesIO(json.dumps({'dataset':'kpi.cusc','owner':'api','bucket':'app'}).encode())}
        with patch.dict(os.environ,env),patch.object(scope,'inspect_api_silver',return_value={}):
            self.assertEqual(scope.require_application_scope(client)['mode'],'api_main')
        env['KPI_API_BUCKET']='other'
        with patch.dict(os.environ,env),self.assertRaises(RuntimeError):scope.require_application_scope(client)

    def test_incompatible_document_schema_is_refused(self):
        with patch.object(scope,'trino_rows',return_value=[['ma_chi_tieu','varchar']]),self.assertRaisesRegex(RuntimeError,'Incompatible'):
            scope.inspect_api_silver()
