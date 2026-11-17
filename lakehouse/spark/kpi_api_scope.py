"""API KPI writes are restricted to the owned Universal API sandbox.
No enable-production switch. Both local scope and remote bucket ownership must
match before creating a client that can write application data.
"""
import json
import os
from pathlib import Path
import re

PLAN_PATH = Path("/sandbox/plan.json")


def api_enabled():
    return os.environ.get("KPI_API_ENABLED", "false").lower() == "true"


def document_writes_blocked():
    return api_enabled() and os.environ.get("KPI_SOURCE_OWNER") == "api"


def trino_rows(sql):
    import requests
    base = os.environ.get("TRINO_HTTP_URL", "http://trino:8080").rstrip("/")
    headers = {"X-Trino-User":"kpi_api_readiness", "X-Trino-Catalog":"lakehouse"}
    response = requests.post(base+"/v1/statement",data=sql.encode(),headers=headers,timeout=30)
    rows=[]
    for _ in range(10000):
        response.raise_for_status();value=response.json()
        if value.get("error"):raise RuntimeError("KPI Trino query failed: "+value['error'].get('errorName','unknown'))
        rows.extend(value.get("data",[]))
        uri=value.get("nextUri")
        if not uri:return rows
        from urllib.parse import urlsplit
        if urlsplit(uri).netloc != urlsplit(base).netloc:raise RuntimeError("Trino pagination escaped configured coordinator")
        response=requests.get(uri,headers=headers,timeout=30)
    raise RuntimeError("Trino pagination bound exceeded")


def inspect_api_silver(strict=True):
    from api_dataset_registry import get_dataset_config
    config=get_dataset_config("kpi.cusc")
    result={}
    for table in (config.silver_table,config.quarantine_table):
        name=table.split('.')[-1]
        actual=trino_rows("SELECT column_name,data_type FROM lakehouse.information_schema.columns WHERE table_schema='silver' AND table_name='"+name+"' ORDER BY ordinal_position")
        expected={config.canonical_field(f.name):{'string':'varchar','boolean':'boolean','double':'double','timestamp':'timestamp(6)'}.get(f.dataType.simpleString(),f.dataType.simpleString()) for f in config.spark_source_schema}
        for key in ('_source_system','_source_type','_dataset','_schema_version','_ingestion_mode','_batch_id','_record_checksum'):expected[key]='varchar'
        for key in ('_source_updated_at','_ingested_at'):expected[key]='timestamp(6)'
        expected.update({'_silver_updated_at':'timestamp(6)'} if table==config.silver_table else {'_business_key':'varchar','rejection_reason':'varchar','rejected_at':'timestamp(6)'})
        current=dict(actual)
        compatible=not actual or (set(current)==set(expected) and all(
            current[k] in ("timestamp(6)","timestamp(6) with time zone") if value=="timestamp(6)" else current[k]==value
            for k,value in expected.items()))
        result[table]={'exists':bool(actual),'compatible':compatible,'columns':actual}
        if strict and not compatible:raise RuntimeError("Incompatible KPI API schema: "+table+"; retain existing data, migration requires review")
    return result


def require_application_scope(client=None):
    if not document_writes_blocked():raise RuntimeError("KPI API is disabled or API is not the selected source owner")
    for env, pinned in (("S3_BUCKET_NAME","KPI_API_BUCKET"),("NESSIE_API_URL","KPI_API_NESSIE_URL"),
                        ("DBT_GOLD_WORKER_URL","KPI_API_WORKER_URL"),("TRINO_HTTP_URL","KPI_API_TRINO_URL")):
        if not os.environ.get(pinned) or os.environ.get(env) != os.environ[pinned]:raise RuntimeError("KPI API application endpoint policy mismatch: "+env)
    if os.environ.get("GOLD_TARGET_REF","main") != "main":raise RuntimeError("KPI API application requires main")
    bucket=os.environ['S3_BUCKET_NAME']
    if client is None:
        from bronze_writer import get_s3_client
        client=get_s3_client()
    owner=json.loads(client.get_object(Bucket=bucket,Key="orchestration/kpi_source_owner.json")["Body"].read())
    if owner != {"dataset":"kpi.cusc","owner":"api","bucket":bucket}:raise RuntimeError("Missing or conflicting KPI API source ownership marker")
    inspect_api_silver()
    return {"target_ref":"main","bucket":bucket,"mode":"api_main"}


def require_api_scope(client=None):
    if not PLAN_PATH.is_file():
        return require_application_scope(client)
    plan = json.loads(PLAN_PATH.read_text(encoding="utf-8"))
    tag = plan.get("tag", "")
    if not isinstance(tag, str) or not re.fullmatch(r"[0-9a-f]{10}", tag):
        raise RuntimeError("Invalid API KPI sandbox tag")
    project, bucket = "lakehouse_universal_sandbox_"+tag, "universal-api-sandbox-"+tag
    expected = {"SANDBOX_TAG":tag, "SANDBOX_PROJECT":project, "S3_BUCKET_NAME":bucket,
        "S3_ENDPOINT":plan.get("s3_endpoint"), "NESSIE_API_URL":"http://sb-nessie:19120/api/v1",
        "GOLD_TARGET_REF":"main", "DBT_GOLD_WORKER_URL":"http://sb-worker:8080",
        "TRINO_HTTP_URL":"http://sb-trino:8080"}
    if (plan.get("suite") != "api" or plan.get("api_kpi") is not True
            or plan.get("project") != project or plan.get("bucket") != bucket
            or plan.get("production_bucket") == bucket
            or not expected["S3_ENDPOINT"]
            or any(os.environ.get(k) != v for k,v in expected.items())):
        raise RuntimeError("API KPI sandbox endpoint/ownership closure failed")
    if client is None:
        from bronze_writer import get_s3_client
        client = get_s3_client()
    owner = json.loads(client.get_object(Bucket=bucket,Key="orchestration/sandbox-owner.json")["Body"].read())
    if owner != {"project":project,"tag":tag}:
        raise RuntimeError("API KPI sandbox bucket owner mismatch")
    return {"target_ref":"main", "bucket":bucket, "project":project, "tag":tag, "mode":"api_sandbox"}
