"""Dashboard package semantics and no-destructive-import policy; no live Superset."""
import json
from copy import deepcopy
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock,patch
import zipfile
import yaml
import superset_kpi_api as kpi


class DashboardTest(unittest.TestCase):
    def test_five_datasets_stable_uuids_and_evaluated_indicator_metric(self):
        a=kpi.bundle('Q4/2026');b=kpi.bundle('Q1/2027')
        self.assertEqual([d['uuid'] for d in a['datasets']],[d['uuid'] for d in b['datasets']])
        self.assertEqual(len(a['datasets']),5)
        self.assertEqual(a['dashboard']['slug'],'kpi-cusc-api')
        self.assertEqual(a['charts'][0][0]['params']['metric']['sqlExpression'],kpi.EVALUATED)
        self.assertEqual(a['dashboard']['metadata']['native_filter_configuration'][0]['defaultDataMask']['filterState']['value'],['Q4/2026'])
        self.assertIn('heuristic',a['dashboard']['description'])

    def test_export_package_contains_all_artifacts(self):
        with tempfile.TemporaryDirectory() as folder:
            p=kpi.package(kpi.bundle('Q4/2026'),Path(folder)/'test.zip')
            with zipfile.ZipFile(p) as z:
                self.assertIsNone(z.testzip())
                self.assertEqual(sum('/datasets/' in n for n in z.namelist()),5)
                self.assertEqual(sum('/charts/' in n for n in z.namelist()),11)

    def test_business_metrics_do_not_average_department_rates(self):
        value=kpi.bundle('Q4/2026')
        cards=[c for c,u in value['charts'][:4]]
        self.assertEqual(cards[3]['params']['metric']['sqlExpression'],kpi.RATE)
        self.assertNotIn('AVG(',kpi.RATE)
        self.assertIn('NULLIF',kpi.RATE)
        self.assertEqual([c['params']['metric']['sqlExpression'] for c in cards[:3]],
                         [kpi.EVALUATED,kpi.PASSED,kpi.FAILED])

    def test_filter_scope_and_failure_worklist(self):
        value=kpi.bundle('Q4/2026')
        quarter,unit,indicator=value['dashboard']['metadata']['native_filter_configuration']
        self.assertEqual(quarter['scope']['excluded'],[9,10,11])
        self.assertEqual(indicator['scope']['excluded'],list(range(1,7)))
        self.assertEqual(unit['scope']['excluded'],[])
        worklist=value['charts'][6][0]['params']
        self.assertEqual(worklist['adhoc_filters'][0]['comparator'],'KHÔNG ĐẠT')
        self.assertIn('hanh_dong_khac_phuc',worklist['all_columns'])
        self.assertEqual(value['dashboard']['metadata']['label_colors']['Đạt'],'#16856B')

    def test_vietnamese_labels_compact_layout_and_visible_limits(self):
        value=kpi.bundle('Q4/2026')
        for dataset in value['datasets']:
            self.assertTrue(all(c.get('verbose_name') for c in dataset['columns']))
        position=value['dashboard']['position']
        self.assertEqual([position['CHART-'+str(i)]['meta']['width'] for i in range(1,5)],[3]*4)
        self.assertEqual(position['CHART-1']['meta']['height'],18)
        self.assertEqual(len(position['GRID_ID']['children']),len(set(position['GRID_ID']['children'])))
        for rid in position['GRID_ID']['children']:
            for child in position[rid]['children']:
                self.assertEqual(position[child]['parents'][-1],rid)
        notes=' '.join(n['meta']['code'] for n in position.values() if isinstance(n,dict) and n.get('type')=='MARKDOWN')
        self.assertIn('mô phỏng kiểm thử',notes)
        self.assertIn('không chịu bộ lọc kỳ đánh giá',notes)
        self.assertNotIn('?',notes)

    def test_layout_update_remaps_ids_and_detaches_old_charts_without_delete(self):
        value=kpi.bundle('Q4/2026')
        imported=deepcopy(value['dashboard'])
        for node in imported['position'].values():
            if isinstance(node,dict) and node.get('type')=='CHART':
                node['meta']['chartId']+=100
        imported['position']['OLD']={'type':'CHART','meta':{'chartId':99,'uuid':'obsolete'}}
        metadata=deepcopy(value['dashboard']['metadata'])
        dataset_ids={d['uuid']:i+20 for i,d in enumerate(value['datasets'])}
        for native in metadata['native_filter_configuration']:
            for target in native['targets']:
                target['datasetId']=dataset_ids[target.pop('datasetUuid')]
        client=Mock()
        client.get.return_value.json.return_value={'result':{'json_metadata':json.dumps(metadata)}}
        with patch.object(kpi,'find',return_value=[{'id':3}]),patch.object(kpi,'read_export',return_value={'dashboards':[imported]}),patch.object(kpi,'sync_dataset_columns') as columns:
            kpi.sync_layout(client,'http://test',value)
        updated=json.loads(client.put.call_args.kwargs['json']['json_metadata'])
        self.assertNotIn('OLD',updated['positions'])
        self.assertEqual(updated['positions']['CHART-1']['meta']['chartId'],101)
        self.assertEqual(updated['native_filter_configuration'][0]['chartsInScope'],list(range(101,109)))
        self.assertEqual(updated['native_filter_configuration'][0]['scope']['excluded'],[109,110,111])
        self.assertEqual(columns.call_count,5)
        client.delete.assert_not_called()

    def test_dataset_metadata_refresh_preserves_columns_outside_dashboard(self):
        client=Mock()
        dataset={'table_name':'kpi_chi_tiet_dashboard','schema':'gold','database':{'database_name':'KPI API Trino'},
                 'columns':[{'id':1,'column_name':'ma_chi_tieu'},{'id':2,'column_name':'file_nguon','verbose_name':'Evidence'}]}
        refreshed=deepcopy(dataset)
        refreshed['columns'].append({'id':3,'column_name':'nguyen_nhan'})
        first=Mock();first.json.return_value={'result':dataset}
        second=Mock();second.json.return_value={'result':refreshed}
        client.get.side_effect=[first,second]
        expected={'table_name':'kpi_chi_tiet_dashboard','columns':[{'column_name':'ma_chi_tieu','verbose_name':'Mã chỉ tiêu'},{'column_name':'nguyen_nhan','verbose_name':'Nguyên nhân'}]}
        kpi.sync_dataset_columns(client,'http://test',4,expected)
        self.assertEqual(client.put.call_args_list[0].args[0],'http://test/api/v1/dataset/4/refresh')
        columns=client.put.call_args_list[-1].kwargs['json']['columns']
        self.assertEqual([c['column_name'] for c in columns],['ma_chi_tieu','file_nguon','nguyen_nhan'])
        self.assertEqual(columns[1]['verbose_name'],'Evidence')

    def test_readback_requires_all_dataset_chart_identities(self):
        value=kpi.bundle('Q4/2026')
        with patch.object(kpi,'find',return_value=[]),self.assertRaises(RuntimeError):kpi.verify(Mock(),'http://test',value)

    def test_import_does_not_use_destructive_existing_helper(self):
        source=Path(kpi.__file__).read_text(encoding='utf-8')
        self.assertNotIn('requests.delete',source)
        self.assertNotIn('import_into_superset_api',source)
        with patch('kpi_api_scope.require_api_scope',return_value={'mode':'api_sandbox'}),self.assertRaises(RuntimeError):kpi.provision()

    def test_existing_foreign_dashboard_is_never_overwritten(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'bundle.zip';path.write_bytes(b'test package')
            client=Mock()
            with patch('kpi_api_scope.require_api_scope',return_value={'mode':'api_main'}),patch('kpi_api_scope.trino_rows',side_effect=lambda sql:[['Q4/2026']] if 'max_by' in sql else [[1]]),patch.object(kpi,'package',return_value=path),patch.object(kpi,'session',return_value=(client,'http://test')),patch.object(kpi,'find',return_value=[{'uuid':'foreign'}]),self.assertRaisesRegex(RuntimeError,'another artifact'):
                kpi.provision()
            client.post.assert_not_called();client.delete.assert_not_called();client.close.assert_called_once()

    def test_verified_import_uses_overwrite_without_deleting(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'bundle.zip';path.write_bytes(b'test package')
            client=Mock()
            with patch('kpi_api_scope.require_api_scope',return_value={'mode':'api_main'}),patch('kpi_api_scope.trino_rows',side_effect=lambda sql:[['Q4/2026']] if 'max_by' in sql else [[1]]),patch.object(kpi,'package',return_value=path),patch.object(kpi,'session',return_value=(client,'http://test')),patch.object(kpi,'find',return_value=[]),patch.object(kpi,'sync_layout') as sync,patch.object(kpi,'verify',return_value=7):
                result=kpi.provision()
            self.assertTrue(result['dashboard_verified'])
            self.assertEqual(result['dashboard_id'],7)
            self.assertEqual(client.post.call_args.kwargs['data'],{'overwrite':'true'})
            client.delete.assert_not_called()
            sync.assert_called_once()

    def test_superset_31_catalog_is_in_connection_not_dataset_schema(self):
        value=kpi.bundle('Q4/2026')
        self.assertTrue(value['database']['sqlalchemy_uri'].endswith('/lakehouse/gold'))
        for dataset in value['datasets']:
            self.assertNotIn('catalog',dataset)
            self.assertEqual(dataset['schema'],'gold')

    def test_superset_31_uuid_verification_uses_export_when_list_omits_uuid(self):
        value=kpi.bundle('Q4/2026')
        exported={'dashboards':[value['dashboard']],'datasets':value['datasets'],'charts':[chart for chart,uid in value['charts']]}
        with patch.object(kpi,'find',return_value=[{'id':3,'slug':kpi.SLUG}]),patch.object(kpi,'read_export',return_value=exported):
            self.assertEqual(kpi.verify(Mock(),'http://test',value),3)
            exported['charts']=exported['charts'][:-1]
            with self.assertRaisesRegex(RuntimeError,'chart import incomplete'):kpi.verify(Mock(),'http://test',value)
