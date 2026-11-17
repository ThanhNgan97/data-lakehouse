"""API-KPI foundation contract, no Spark session or network."""
import json
from pathlib import Path
import unittest
from api_dataset_registry import get_dataset_config, KPI_CUSC_API_PATH
from universal_input_contract import validate_input
from spark_kpi_to_silver import bronze_batch_path, require_sandbox
from unittest.mock import Mock, patch
import spark_kpi_to_silver as kpi


class KpiApiContractTest(unittest.TestCase):
    def test_registry_maps_every_field_and_declares_guarded_orchestration(self):
        c=get_dataset_config('kpi.cusc')
        self.assertTrue(c.orchestration_ready)
        self.assertIsNone(c.source_delete_field)
        self.assertEqual(c.business_key,('ma_chi_tieu','quy_danh_gia'))
        self.assertEqual(tuple(c.spark_source_schema.fieldNames()),c.source_fields)
        self.assertEqual(set(c.source_fields),set(c.source_to_canonical))
        schema=json.loads(c.json_schema_path.read_text(encoding='utf-8'))
        self.assertEqual(set(schema['properties']['data']['items']['required']),set(c.source_fields))
        self.assertEqual(KPI_CUSC_API_PATH,'/api/v1/kpi/cusc')
        self.assertEqual(validate_input(dict(input_type="registered_api",dataset_id="kpi.cusc",source_api_url="http://mock/api/v1/kpi/cusc"))["dataset_id"],"kpi.cusc")

    def test_batch_path_is_specific_and_rejects_traversal(self):
        self.assertTrue(bronze_batch_path('batch_001').endswith('/kpi/cusc/batch_id=batch_001/data.parquet'))
        for value in ('','../other','a/b','x?ref=main',None):
            with self.assertRaises(ValueError):bronze_batch_path(value)

    def test_processor_refuses_main_before_any_spark_access(self):
        spark=Mock()
        for ref in ('','main','dbt_gold_test_kpi_api_bad','dbt_gold_test_kpi_other'):
            with patch.dict('os.environ',{'API_KPI_SANDBOX_REF':ref}),self.assertRaises(ValueError):kpi.process_kpi_batch(spark,'batch')
        spark.sql.assert_not_called()
        with patch.dict('os.environ',{'API_KPI_SANDBOX_REF':'dbt_gold_test_kpi_api_0123456789'}):
            self.assertEqual(require_sandbox(),'dbt_gold_test_kpi_api_0123456789')
            with self.assertRaises(RuntimeError):kpi.process_kpi_batch(spark,'batch',merge_to_main=True)
        spark.sql.assert_not_called()

    def test_bronze_sample_fields_cannot_have_json_null(self):
        c=get_dataset_config('kpi.cusc')
        schema=json.loads(c.json_schema_path.read_text(encoding='utf-8'))
        item=schema['properties']['data']['items']
        for field in c.sample_validation_fields:
            self.assertIn(field,item['required'])
            rule=item['properties'][field]
            if 'enum' in rule:
                self.assertNotIn(None,rule['enum'])
            else:
                self.assertNotIn('null',rule.get('type',[]))
