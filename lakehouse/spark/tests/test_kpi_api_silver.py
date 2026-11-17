"""Local Spark transformations and mocked MERGE dispatch; no Nessie/S3 writes."""
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock, patch
import unittest
from pyspark.sql import SparkSession
import spark_kpi_to_silver as kpi
from generic_silver_merge import build_merge_sql


class KpiApiSilverTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('kpi-api-foundation-tests').config('spark.sql.shuffle.partitions','1').config('spark.sql.session.timeZone','UTC').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):cls.spark.stop()

    def row(self, **updates):
        row={name:'test' for name in kpi.CONFIG.source_fields}
        t=datetime(2026,11,3)
        row.update(record_id='stable-id',ma_chi_tieu='VP-API-01',nhom_don_vi='VP',quy_danh_gia='Q1/2026',
            muc_dat_numeric=100.0,muc_dang_ky_numeric=90.0,updated_at=t,is_deleted=False,
            ket_qua_he_thong='\u0110\u1ea0T',_source_system='ctu_ioc',_source_type='api',_dataset='kpi.cusc',
            _schema_version='1.0-demo',_ingestion_mode='incremental',_batch_id='batch',_source_updated_at=t,
            _ingested_at=t,_record_checksum='a')
        row.update(updates)
        return row

    def frame(self,*rows):
        return kpi.map_source_to_canonical(self.spark.createDataFrame(rows,kpi.build_silver_input_schema()))

    def test_mapping_retains_business_fields_and_lineage(self):
        frame=self.frame(self.row())
        valid,invalid=kpi.split_dq(frame)
        self.assertEqual(valid.count(),1);self.assertEqual(invalid.count(),0)
        self.assertEqual(set(frame.columns),set(kpi.COLUMNS))
        self.assertEqual(frame.first()['ma_ban_ghi'],'stable-id')
        self.assertNotIn('record_id',frame.columns)

    def test_invalid_keys_status_delete_and_nonfinite_values_are_quarantined(self):
        rows=[self.row(quy_danh_gia='Q5/2026'),self.row(is_deleted=True),self.row(muc_dat_numeric=float('nan')),
              self.row(nhom_don_vi='PM'),self.row(updated_at=None),self.row(ket_qua_he_thong='UNKNOWN')]
        valid,invalid=kpi.split_dq(self.frame(*rows))
        self.assertEqual(valid.count(),0);self.assertEqual(invalid.count(),len(rows))
        reasons='|'.join(r['rejection_reason'] for r in invalid.collect())
        for name in ('INVALID_QUARTER','UNSUPPORTED_DELETE','NONFINITE_MUC_DAT_NUMERIC','INVALID_UNIT','MISSING_UPDATED_AT','INVALID_STATUS'):
            self.assertIn(name,reasons)

    def test_latest_record_wins_dedup_for_same_business_key(self):
        t=datetime(2026,11,4)
        frame=self.frame(self.row(),self.row(updated_at=t,_source_updated_at=t,_record_checksum='b'))
        row=kpi.deterministic_deduplicate(frame).collect()
        self.assertEqual(len(row),1);self.assertEqual(row[0]['_record_checksum'],'b')

    def test_equal_timestamp_conflicts_block_whole_key(self):
        frame=self.frame(self.row(),self.row(_record_checksum='different'))
        clean,rejected=kpi.split_equal_timestamp_conflicts(frame)
        self.assertEqual(clean.count(),0);self.assertEqual(rejected.count(),2)
        self.assertIn('EQUAL_TIMESTAMP',rejected.first()['rejection_reason'])

    def test_target_classification_newer_stale_duplicate_and_conflict(self):
        target=self.frame(self.row())
        target.createOrReplaceTempView('kpi_api_unit_target')
        t=datetime(2026,11,3)
        source=self.frame(self.row(updated_at=t+timedelta(days=1),_source_updated_at=t+timedelta(days=1),_record_checksum='new'),
            self.row(updated_at=t-timedelta(days=1),_source_updated_at=t-timedelta(days=1)),self.row(),self.row(_record_checksum='conflict'))
        with patch.object(kpi,'CONFIG',SimpleNamespace(silver_table='kpi_api_unit_target')):
            groups=kpi.classify_against_target(self.spark,source)
            self.assertEqual([g.count() for g in groups],[1,1,1,1])

    def test_merge_uses_business_key_and_newer_only_without_delete(self):
        sql=build_merge_sql(target_table=kpi.CONFIG.silver_table,source_view='source',business_key=kpi.BUSINESS_KEY,
            source_columns=kpi.COLUMNS,source_updated_field=kpi.UPDATED,delete_field=None)
        self.assertIn('t.ma_chi_tieu = s.ma_chi_tieu',sql)
        self.assertIn('t.quy_danh_gia = s.quy_danh_gia',sql)
        self.assertIn('s.thoi_gian_cap_nhat_nguon > t.thoi_gian_cap_nhat_nguon',sql)
        self.assertNotIn('THEN DELETE',sql)

    def test_quarantine_preserves_identity_and_rejection_reason(self):
        from generic_silver_quarantine import prepare_quarantine_rows
        _, rejected=kpi.split_dq(self.frame(self.row(is_deleted=True)))
        prepared=prepare_quarantine_rows(rejected,business_key=kpi.BUSINESS_KEY,
            output_columns=[*kpi.COLUMNS,'_business_key','rejection_reason','rejected_at'])
        row=prepared.first()
        self.assertEqual(row['_business_key'],'VP-API-01|Q1/2026')
        self.assertEqual(row['_batch_id'],'batch')
        self.assertIn('UNSUPPORTED_DELETE',row['rejection_reason'])
        self.assertIsNotNone(row['rejected_at'])
