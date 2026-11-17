"""Read-only application KPI readiness; no activation, marker writes or schema migration."""
import argparse
import json
from pathlib import Path
import subprocess


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--scheduler',default='demo-airflow-scheduler')
    args=parser.parse_args()
    probe = """
import json,os,requests
from kpi_api_scope import inspect_api_silver,require_application_scope,api_enabled,document_writes_blocked
r={'read_only':True,'enabled':api_enabled(),'api_source_owner':document_writes_blocked(),'checks':{}}
for name,fn in [('schema',lambda:inspect_api_silver(strict=False)),('activation_policy',require_application_scope)]:
 try:
  detail=fn()
  ok=all(item['compatible'] for item in detail.values()) if name=='schema' else True
  r['checks'][name]={'status':'PASS' if ok else 'BLOCKED','detail':detail}
  if not ok:r['checks'][name]['reason']='Existing KPI schema requires review; no migration performed'
 except Exception as e:r['checks'][name]={'status':'BLOCKED','reason':str(e)}
for name,url in [('superset',os.getenv('SUPERSET_URL','http://superset:8088').rstrip('/')+'/health'),('worker',os.getenv('DBT_GOLD_WORKER_URL','http://dbt-worker:8080').rstrip('/')+'/health')]:
 try:
  response=requests.get(url,timeout=10);response.raise_for_status();r['checks'][name]={'status':'PASS'}
 except Exception as e:r['checks'][name]={'status':'BLOCKED','reason':type(e).__name__}
r['status']='PASS' if all(x['status']=='PASS' for x in r['checks'].values()) else 'BLOCKED'
print(json.dumps(r))
"""
    result=subprocess.run(['docker','exec','-e','PYTHONDONTWRITEBYTECODE=1','-e','PYTHONPATH=/opt/airflow/spark',args.scheduler,'python','-c',probe],capture_output=True,text=True,timeout=120)
    if result.returncode:raise RuntimeError('Readiness probe failed; no configuration changed')
    report=json.loads(result.stdout)
    folder=Path(__file__).resolve().parents[1]/'.runtime/kpi-dbt/api-kpi3'
    folder.mkdir(parents=True,exist_ok=True)
    path=folder/'readiness.json';path.write_text(json.dumps(report,indent=2),encoding='utf-8')
    print('KPI_API_READINESS='+report['status'])
    print('KPI_API_READINESS_REPORT='+str(path))
    for name,value in report['checks'].items():print(name+'='+value['status']+('; '+value.get('reason','') if value['status']!='PASS' else ''))


if __name__=='__main__':main()
