# -*- coding: utf-8 -*-
"""Universal AI-Augmented Data Lakehouse Pipeline.

This DAG dynamically ingests ANY incoming dataset:
1. Samples incoming files or payloads
2. Leverages Gemini AI (Control Plane) to profile schema and determine routing
3. Routes dynamically via BranchPythonOperator:
   - Branch A: Legacy KPI Document Pipeline (DOCX/PDF)
   - Branch B: Registered Education APIs (CTU IOC)
   - Branch C: Generic Autonomous Lakehouse (Any CSV/JSON/DB dump -> Iceberg Silver/Gold)
4. Smoke tests Trino query engine to ensure instant Superset visualization readiness
"""

from __future__ import annotations

import json
import hashlib
import os
import re
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

# Thêm /opt/airflow/spark vào sys.path để nạp router và config
SPARK_DIR = "/opt/airflow/spark"
if SPARK_DIR not in sys.path:
    sys.path.insert(0, SPARK_DIR)

from relational_context import build_context_manifest, parse_context_object_key
from ozone_object_lifecycle import archive_object
from universal_input_contract import API_INPUT, FILE_INPUT, validate_input


UNIVERSAL_DAG_ID = "universal_lakehouse_pipeline"
API_COMMANDS = (
    "api-preflight", "ingest-bronze", "validate-bronze", "process-silver",
    "validate-silver", "prepare-gold", "process-gold", "validate-gold",
    "publish-gold",
)
DBT_API_COMMANDS = frozenset(("prepare-gold", "process-gold", "validate-gold", "publish-gold"))


def api_task_id(command):
    """Expose the dbt lifecycle in the graph without changing CLI commands."""
    return ("dbt_" if command in DBT_API_COMMANDS else "") + command.replace("-", "_")


def _input_conf(context):
    run = context.get("dag_run")
    return run.conf if run and run.conf else {}


def _api_context(context):
    conf = _input_conf(context)
    envelope = validate_input(conf)
    if envelope["input_type"] != API_INPUT:
        raise AirflowException("API task requires an explicit registered_api input")
    from api_dataset_registry import get_dataset_config
    config = get_dataset_config(envelope["dataset_id"])
    run_id = context.get("run_id")
    if not isinstance(run_id, str) or not run_id:
        raise AirflowException("Missing Universal run identity")
    if config.dataset == "kpi.cusc":
        from kpi_api_scope import require_api_scope
        require_api_scope()
    # Prevent collisions with the same manually supplied run_id on the old API DAG.
    return config, UNIVERSAL_DAG_ID + "::" + run_id, conf


def run_api_command(command, **context):
    if command not in API_COMMANDS:
        raise AirflowException("Unsupported API command")
    config, run_id, conf = _api_context(context)
    env = dict(os.environ, SOURCE_API_URL=conf["source_api_url"],
               SOURCE_API_KEY=conf.get("source_api_key", ""), PYTHONUNBUFFERED="1")
    # An absent explicit token must not silently authenticate with another profile.
    env.pop("CTU_IOC_API_KEY", None)
    env.pop("MOCK_API_KEY", None)
    if config.dataset == "kpi.cusc":
        from kpi_api_scope import require_api_scope
        env["KPI_GOLD_MODE"] = require_api_scope()["mode"]
    result = subprocess.run(
        [sys.executable, "api_dataset_orchestration.py", command,
         "--dataset-id", config.dataset, "--run-id", run_id,
         "--receipt-dag-id", UNIVERSAL_DAG_ID],
        cwd=SPARK_DIR, env=env, timeout=1800, check=False,
    )
    if result.returncode != 0:
        raise AirflowException("API command failed: " + command)



def _kpi_run_id(context):
    from kpi_api_scope import document_writes_blocked
    if document_writes_blocked():
        raise AirflowException("Document KPI writes are blocked while API owns the dataset")
    if validate_input(_input_conf(context))["input_type"] != FILE_INPUT:
        raise AirflowException("KPI requires file input")
    if context["ti"].xcom_pull(task_ids="branch_router", key="return_value") != "kpi_flow.ingest_bronze":
        raise AirflowException("KPI branch was not selected")
    run_id = context.get("run_id")
    if not isinstance(run_id, str) or not run_id:
        raise AirflowException("Missing KPI run identity")
    return UNIVERSAL_DAG_ID + "::" + run_id


def run_kpi_command(phase, **context):
    if phase not in ("prepare", "build", "validate", "publish", "complete"):
        raise AirflowException("Unsupported KPI phase")
    run_id = _kpi_run_id(context)
    env = dict(os.environ, PYTHONUNBUFFERED="1")
    env.setdefault("GOLD_TARGET_REF", "main")
    # The isolated Universal sandbox uses its own Nessie main. A non-main
    # override must never silently select a production mode.
    mode = "universal" if env["GOLD_TARGET_REF"] == "main" else "sandbox"
    result = subprocess.run([sys.executable, "kpi_gold_orchestration.py", phase,
        "--run-id", run_id, "--mode", mode], cwd=SPARK_DIR, env=env,
        timeout=1800, capture_output=True, text=True, check=False)
    if result.stdout:
        print(result.stdout)
    if result.stderr:
        print(result.stderr, file=sys.stderr)
    if result.returncode:
        raise AirflowException("KPI command failed: " + phase)
    if phase in ("publish", "complete"):
        from dbt_gold_contract import KPI_OUTPUTS
        value = json.loads(result.stdout)
        if (value.get("dataset_id") != "kpi.cusc" or value.get("run_id") != run_id
                or value.get("status") != "PUBLISHED" or value.get("target_ref") != env["GOLD_TARGET_REF"]
                or not value.get("published_hash")
                or value.get("gold_tables") != ["lakehouse.gold." + name for name in KPI_OUTPUTS]):
            raise AirflowException("KPI completion identity/output mismatch")
        return value


def completed_kpi_result(context):
    result = run_kpi_command("complete", **context)
    published = context["ti"].xcom_pull(task_ids="kpi_flow.dbt_publish_gold", key="return_value")
    if result != published:
        raise AirflowException("KPI publication receipt differs from this DAG run")
    return result

def _api_receipt(context):
    from api_run_receipt import ApiRunReceiptStore, source_hash
    config, run_id, conf = _api_context(context)
    receipt = ApiRunReceiptStore().load(UNIVERSAL_DAG_ID, run_id, config)
    if receipt["source_sha256"] != source_hash(conf["source_api_url"]):
        raise AirflowException("API source changed within the same run")
    return config, run_id, receipt


def choose_ingestion_result(**context):
    _, _, receipt = _api_receipt(context)
    if receipt["status"] == "COMMITTED":
        return "api_flow.validate_bronze"
    if receipt["status"] == "NO_CHANGE":
        return "api_flow.no_change"
    raise AirflowException("Ingestion has no terminal receipt; controlled recovery required")


def record_no_change(**context):
    _, _, receipt = _api_receipt(context)
    if receipt["status"] != "NO_CHANGE":
        raise AirflowException("No-change task received a committed or incomplete run")
    return {"status": "NO_CHANGE", "published_by_this_run": False}


def complete_api_flow(**context):
    config, run_id, receipt = _api_receipt(context)
    if receipt["status"] not in ("COMMITTED", "NO_CHANGE"):
        raise AirflowException("API flow lacks a terminal receipt")
    updated = receipt["status"] == "COMMITTED"
    if updated:
        from dbt_gold_runtime import load
        if config.dataset == "kpi.cusc":
            from kpi_api_scope import require_api_scope
            state = load(config, run_id, kpi_mode=require_api_scope()["mode"])
        else:
            state = load(config, run_id)
        if state["phase"] != "published":
            raise AirflowException("API Gold bundle has not been published")
    if config.dataset == "kpi.cusc":
        return {"dataset_id":config.dataset,"status":"UPDATED" if updated else "NO_CHANGE",
                "published_by_this_run":updated,"dashboard_slug":None,"dashboard_status":"NOT_CONFIGURED"}
    # Registered APIs use their existing dashboard. Do not provision generic charts.
    return {"dataset_id": config.dataset, "status": "UPDATED" if updated else "NO_CHANGE",
            "published_by_this_run": updated,
            "dashboard_slug": "ctu-ioc-" + config.dataset.rsplit(".", 1)[-1].replace("_", "-")}


def completed_api_result(context):
    """Only a completed, identity-matched API branch may enter shared tasks."""
    expected = complete_api_flow(**context)
    actual = context["ti"].xcom_pull(task_ids="api_flow.complete", key="return_value")
    if actual != expected:
        raise AirflowException("Missing or mismatched API completion result")
    return expected

default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}


# =====================================================================
# TASK 1: AI SEMANTIC PROFILER & ROUTER
# =====================================================================

def _get_s3_client():
    """Tạo S3 client kết nối tới Apache Ozone S3 Gateway."""
    import boto3
    from env_config import S3_ACCESS_KEY, S3_ENDPOINT, S3_SECRET_KEY
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
    )


def _list_s3_objects(s3, bucket: str, prefix: str):
    """List every object below a prefix, including pages beyond S3's 1,000-key limit."""
    objects = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objects.extend(page.get("Contents", []))
    return objects


def _download_staging_object(s3, bucket: str, key: str, downloads_dir: Path) -> str:
    """Preserve the nested key locally so equal names such as part_0.parquet never collide."""
    relative = Path(key.replace("staging/", "", 1))
    local_target = downloads_dir / relative
    local_target.parent.mkdir(parents=True, exist_ok=True)
    s3.download_file(bucket, key, str(local_target))
    return str(local_target)


def run_ai_semantic_profiling(**context):
    """Lấy mẫu dữ liệu và gọi AI Semantic Profiler để đưa ra quyết định định tuyến.
    Ưu tiên 1: input_path từ dag_run.conf
    Ưu tiên 2: Tự động quét file mới nhất trong Ozone staging/
    Ưu tiên 3: Dùng file mẫu testdata/dynamic_sample_tuition.json
    """
    dag_run = context.get("dag_run")
    run_id = context.get("run_id", "manual_run")
    conf = dag_run.conf if dag_run and dag_run.conf else {}
    envelope = validate_input(conf)
    if envelope["input_type"] == API_INPUT:
        # Preserve the original graph; registered contracts need no AI or staging scan.
        ti = context["ti"]
        ti.xcom_push(key="route_target", value=API_INPUT)
        ti.xcom_push(key="registered_dataset_id", value=envelope["dataset_id"])
        return envelope

    input_path = conf.get("input_path")
    context_id = conf.get("context_id")
    airbyte_job_id = conf.get("airbyte_job_id")
    source_name = conf.get("source_name", "")
    s3_staging_key = None
    context_manifest_file = None
    context_objects = None

    from env_config import S3_BUCKET_NAME
    downloads_dir = Path("/opt/airflow/spark/.staging_downloads")
    downloads_dir.mkdir(parents=True, exist_ok=True)

    # Ưu tiên 1: Có truyền input_path cụ thể
    if input_path:
        if input_path.startswith("staging/") or input_path.startswith("s3://"):
            s3_key = input_path.replace(f"s3://{S3_BUCKET_NAME}/", "").lstrip("/")
            s3 = _get_s3_client()
            input_path = _download_staging_object(
                s3, S3_BUCKET_NAME, s3_key, downloads_dir
            )
            source_name = Path(s3_key).name
            s3_staging_key = s3_key
            parsed = parse_context_object_key(s3_key)
            if parsed:
                context_id = parsed["context_id"]
            print(f"📥 [Ozone] Đã tải file từ '{s3_key}' về '{input_path}'")

    # Ưu tiên 2: Tự động quét trạm staging/ trên Ozone
    if not input_path:
        try:
            s3 = _get_s3_client()
            staging_prefix = f"staging/{context_id}/" if context_id else "staging/"
            contents = _list_s3_objects(s3, S3_BUCKET_NAME, staging_prefix)
            staging_items = [
                obj for obj in contents
                if obj.get("Size", 0) > 0 and obj.get("Key") != "staging/"
            ]
            if staging_items:
                # Sắp xếp lấy file mới nhất (LastModified)
                staging_items.sort(key=lambda x: x["LastModified"], reverse=True)
                latest_item = staging_items[0]
                s3_staging_key = latest_item["Key"]
                filename = Path(s3_staging_key).name
                input_path = _download_staging_object(
                    s3, S3_BUCKET_NAME, s3_staging_key, downloads_dir
                )
                source_name = filename
                parsed = parse_context_object_key(s3_staging_key)
                if parsed:
                    context_id = parsed["context_id"]
                print(f"🔍 [Ozone Staging] Tự động phát hiện file mới trong staging/: '{s3_staging_key}' ({latest_item.get('Size', 0)} bytes)")
        except Exception as se:
            print(f"⚠️ [Ozone Staging Scan] Không thể quét staging/: {se}")

    # Ưu tiên 3: Fallback file mẫu demo nếu cả 2 nguồn trên đều rỗng
    if not input_path:
        default_test_file = "/opt/airflow/spark/testdata/dynamic_sample_tuition.json"
        if os.path.exists(default_test_file):
            input_path = default_test_file
            source_name = "dynamic_sample_tuition.json"
            print("ℹ️ [Fallback] Ozone staging rỗng, sử dụng file mẫu mặc định để demo.")
        else:
            raise ValueError("Không tìm thấy dữ liệu trong staging/ và không có default test file!")

    # Airbyte relational landing: only an explicit Airbyte-triggered run may
    # process a whole context. Folder depth alone is not a routing signal;
    # manual UI uploads also have a nested staging path.
    is_airbyte_relational_run = airbyte_job_id is not None and bool(context_id)
    if (
        is_airbyte_relational_run
        and s3_staging_key
        and parse_context_object_key(s3_staging_key)
    ):
        s3 = _get_s3_client()
        context_objects = _list_s3_objects(
            s3, S3_BUCKET_NAME, f"staging/{context_id}/"
        )
        manifest = build_context_manifest(
            context_objects,
            context_id,
            bucket=S3_BUCKET_NAME,
            batch_id=(f"airbyte_job_{airbyte_job_id}" if airbyte_job_id else run_id),
        )
        if manifest["objects"]:
            manifests_dir = Path("/opt/airflow/spark/.context_manifests")
            manifests_dir.mkdir(parents=True, exist_ok=True)
            clean_run_id = "".join(c if c.isalnum() else "_" for c in run_id)
            context_manifest_file = str(
                manifests_dir / f"{context_id}_{clean_run_id}.json"
            )
            with open(context_manifest_file, "w", encoding="utf-8") as handle:
                json.dump(manifest, handle, ensure_ascii=False, indent=2)
            print(
                f"📦 [Relational Context] '{context_id}': "
                f"{len(manifest['entities'])} entities, {len(manifest['objects'])} objects"
            )

    print(f"🔍 [AI Profiler] Đang phân tích mẫu dữ liệu từ '{input_path}' (Source: {source_name})...")

    # Gọi module ai_dataset_router
    from ai_dataset_router import route_from_file_path

    decision = route_from_file_path(input_path)
    if context_manifest_file:
        safe_context = "".join(
            char if char.isalnum() or char == "_" else "_" for char in context_id.lower()
        ).strip("_")
        decision.dataset_entity = f"{safe_context}_context"
        decision.route_target = "relational_context"
        decision.target_silver_table = f"lakehouse.silver.{safe_context}__context"
        decision.target_quarantine_table = f"lakehouse.silver.{safe_context}__quarantine"
        decision.target_gold_table = f"lakehouse.gold.{safe_context}_context"
        decision.reasoning = (
            f"Phát hiện Airbyte relational context '{context_id}' với nhiều entity; "
            "định tuyến theo manifest thay vì xử lý một file riêng lẻ."
        )
    if conf.get("gold_mode", "auto") == "silver_only" and decision.route_target != "generic_dynamic":
        raise ValueError("silver_only is supported only for the Generic file route")
    print("✅ [AI Profiler] Quyết định định tuyến:")
    print(decision.model_dump_json(indent=2))

    # Lưu decision ra file để Spark processor tái sử dụng không cần gọi lại LLM
    decisions_dir = Path("/opt/airflow/spark/.routing_decisions")
    decisions_dir.mkdir(parents=True, exist_ok=True)
    clean_run_id = "".join(c if c.isalnum() else "_" for c in run_id)
    decision_file_path = str(decisions_dir / f"decision_{clean_run_id}.json")

    with open(decision_file_path, "w", encoding="utf-8") as f:
        f.write(decision.model_dump_json(indent=2))

    # Nếu tài liệu đã được bóc tách sang JSON bảng, cập nhật input_path cho Spark Processor
    effective_input_path = decision.extracted_json_path if decision.extracted_json_path else input_path

    # Đẩy các thông tin quan trọng lên XCom
    ti = context["ti"]
    ti.xcom_push(key="route_target", value=decision.route_target)
    ti.xcom_push(key="decision_file", value=decision_file_path)
    ti.xcom_push(key="input_path", value=effective_input_path)
    ti.xcom_push(key="source_name", value=source_name)
    ti.xcom_push(key="s3_staging_key", value=s3_staging_key)
    ti.xcom_push(key="context_id", value=context_id)
    ti.xcom_push(key="context_manifest", value=context_manifest_file)
    ti.xcom_push(key="dataset_entity", value=decision.dataset_entity)
    ti.xcom_push(key="registered_dataset_id", value=decision.registered_dataset_id)
    ti.xcom_push(key="target_silver_table", value=decision.target_silver_table)
    ti.xcom_push(key="target_gold_table", value=decision.target_gold_table)


# =====================================================================
# TASK 2: BRANCH ROUTER
# =====================================================================

def determine_branch(**context):
    """Đọc XCom và trả về Task ID của nhánh được chọn."""
    ti = context["ti"]
    envelope = validate_input(_input_conf(context))
    if envelope["input_type"] == API_INPUT:
        if (ti.xcom_pull(task_ids="ai_semantic_profiler", key="route_target") != API_INPUT
                or ti.xcom_pull(task_ids="ai_semantic_profiler", key="registered_dataset_id") != envelope["dataset_id"]):
            raise AirflowException("API routing context mismatch")
        return "api_flow.api_preflight"
    route_target = ti.xcom_pull(task_ids="ai_semantic_profiler", key="route_target")
    input_path = ti.xcom_pull(task_ids="ai_semantic_profiler", key="input_path") or ""
    print(f"🔀 [Branch Router] Route target nhận được từ AI: '{route_target}'")

    if route_target == "legacy_kpi":
        from kpi_api_scope import document_writes_blocked
        if document_writes_blocked():
            raise AirflowException("KPI source is owned by API; document ingestion is disabled before staging writes")
        # Legacy KPI is an OCR/document flow. Structured KPI files are already
        # parsed datasets and belong in the generic Spark transformation flow.
        extension = Path(input_path).suffix.lower()
        if extension in {".pdf", ".doc", ".docx"}:
            return "kpi_flow.ingest_bronze"
        print(
            f"Structured KPI input '{extension or 'unknown'}' detected; "
            "routing to generic processor instead of document OCR."
        )
        return "generic_flow.process_dynamic_silver_gold"
    elif route_target == "registered_api":
        raise AirflowException(
            "This file matches a registered API schema. File import for that contract "
            "is not supported; use an explicit registered_api request. No latest batch will be substituted."
        )
    elif route_target == "relational_context":
        return "relational_flow.process_relational_context"
    else:
        return "generic_flow.process_dynamic_silver_gold"


# =====================================================================
# TASK 4: SMOKE TEST TRINO
# =====================================================================

def _trino_rest_query(sql: str) -> bool:
    """Run a Trino statement to completion through the REST protocol."""
    import urllib.request
    trino_host = os.environ.get("TRINO_HOST", "trino")
    trino_port = os.environ.get("TRINO_PORT", "8080")
    statement_url = f"http://{trino_host}:{trino_port}/v1/statement"

    headers = {
        "X-Trino-User": "airflow",
        "X-Trino-Catalog": "lakehouse",
        "X-Trino-Source": "universal_lakehouse_pipeline",
        "Content-Type": "text/plain; charset=utf-8",
    }
    request = urllib.request.Request(
        statement_url,
        data=sql.encode("utf-8"),
        headers=headers,
        method="POST",
    )
    try:
        for _ in range(10_000):
            with urllib.request.urlopen(request, timeout=30) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            if payload.get("error"):
                print(f"⚠️ Trino query error: {payload['error'].get('message')}")
                return False
            next_uri = payload.get("nextUri")
            if not next_uri:
                return True
            request = urllib.request.Request(next_uri, headers=headers, method="GET")
        print("⚠️ Trino query exceeded the REST response-page limit.")
        return False
    except Exception as exc:
        print(f"⚠️ Trino connection error: {exc}")
        return False


def resolved_file_outputs(context):
    """Resolve completed outputs, never infer no-Gold from a failed/missing build."""
    ti = context["ti"]
    silver = ti.xcom_pull(task_ids="ai_semantic_profiler", key="target_silver_table")
    gold = ti.xcom_pull(task_ids="ai_semantic_profiler", key="target_gold_table")
    route = ti.xcom_pull(task_ids="ai_semantic_profiler", key="route_target")
    decision_file = ti.xcom_pull(task_ids="ai_semantic_profiler", key="decision_file")
    selected = ti.xcom_pull(task_ids="branch_router", key="return_value")
    generic = selected == "generic_flow.process_dynamic_silver_gold" or route == "generic_dynamic"
    if generic:
        if not decision_file:
            raise RuntimeError("Generic run has no decision/output receipt")
        path = Path(decision_file)
        result = json.loads(Path(str(path) + ".result.json").read_text(encoding="utf-8"))
        planned = json.loads(path.read_text(encoding="utf-8"))
        mode = _input_conf(context).get("gold_mode", "auto")
        if (result.get("contract_version") != "generic_file_output_v1"
                or result.get("run_id") != context.get("run_id") or result.get("status") != "SUCCESS"
                or result.get("decision_sha256") != hashlib.sha256(path.read_bytes()).hexdigest()
                or result.get("gold_mode") != mode
                or result.get("silver_table") != planned.get("target_silver_table")
                or type(result.get("gold_materialized")) is not bool):
            raise RuntimeError("Generic output receipt identity/contract mismatch")
        silver, gold = result["silver_table"], result.get("gold_table")
        if mode == "silver_only":
            if result["gold_materialized"] or gold is not None:
                raise RuntimeError("Silver-only receipt unexpectedly contains Gold")
        elif not result["gold_materialized"] or gold != planned.get("target_gold_table"):
            raise RuntimeError("Required Generic Gold output was not materialized")
    elif ti.xcom_pull(task_ids="ai_semantic_profiler", key="context_manifest"):
        if not decision_file:
            raise RuntimeError("Relational run has no refined decision")
        refined = json.loads(Path(decision_file).read_text(encoding="utf-8"))
        silver, gold = refined.get("target_silver_table"), refined.get("target_gold_table")
    if not isinstance(silver, str) or not re.fullmatch(r"lakehouse\.silver\.[A-Za-z_][A-Za-z0-9_]*", silver):
        raise RuntimeError("Missing or invalid Silver output table")
    if gold is None and not (generic and _input_conf(context).get("gold_mode") == "silver_only"):
        raise RuntimeError("Missing required Gold output; no fallback table is allowed")
    if gold is not None and (not isinstance(gold, str) or not re.fullmatch(r"lakehouse\.gold\.[A-Za-z_][A-Za-z0-9_]*", gold)):
        raise RuntimeError("Invalid Gold output table")
    return {"silver_table": silver, "gold_table": gold, "gold_materialized": gold is not None}


def smoke_test_trino(**context):
    """Fail closed on required output queries; archive only after success."""
    if validate_input(_input_conf(context))["input_type"] == API_INPUT:
        result = completed_api_result(context)
        # For NO_CHANGE, query the already published tables, never rebuild/publish.
        from api_dataset_orchestration import command_trino_smoke_test
        config, run_id, _ = _api_context(context)
        command_trino_smoke_test(config, run_id)
        return dict(result, smoke_passed=True)
    ti = context["ti"]
    outputs = resolved_file_outputs(context)
    s3_staging_key = ti.xcom_pull(task_ids="ai_semantic_profiler", key="s3_staging_key")
    context_manifest = ti.xcom_pull(task_ids="ai_semantic_profiler", key="context_manifest")
    selected_kpi = ti.xcom_pull(task_ids="branch_router", key="return_value") == "kpi_flow.ingest_bronze"
    kpi_result = completed_kpi_result(context) if selected_kpi else None
    required = [outputs["silver_table"]]
    if outputs["gold_materialized"]:
        required.append(outputs["gold_table"])
    if kpi_result:
        required = [outputs["silver_table"], *kpi_result["gold_tables"]]
    for table in required:
        if not _trino_rest_query(f"SELECT * FROM {table} LIMIT 1"):
            raise RuntimeError("Required output is not queryable through Trino: " + table)
    print("FILE_OUTPUT_SMOKE=PASS; gold_materialized=" + str(outputs["gold_materialized"]))

    # Relational contexts are committed and archived atomically by manifest.
    if context_manifest and os.path.exists(context_manifest):
        try:
            with open(context_manifest, "r", encoding="utf-8") as handle:
                manifest = json.load(handle)
            from env_config import S3_BUCKET_NAME
            s3 = _get_s3_client()
            safe_batch = "".join(
                char if char.isalnum() or char in "_-" else "_"
                for char in str(manifest.get("batch_id") or "batch")
            )
            context_id = manifest["context_id"]
            archived = 0
            for item in manifest.get("objects", []):
                key = item["key"]
                try:
                    s3.head_object(Bucket=S3_BUCKET_NAME, Key=key)
                except Exception:
                    continue
                archive_object(
                    s3,
                    bucket=S3_BUCKET_NAME,
                    source_key=key,
                    archive_prefix=f"archive/processed/batch_id={safe_batch}",
                )
                archived += 1
            print(
                f"✅ [Context Archive] Đã archive {archived} object của "
                f"context '{context_id}', batch '{safe_batch}'."
            )
        except Exception as exc:
            raise RuntimeError(f"Không thể archive relational context: {exc}") from exc
    # Tự động lưu file nguồn đơn lẻ từ Ozone staging/ sang archive/processed/
    elif s3_staging_key:
        try:
            from env_config import ARCHIVE_PROCESSED_PREFIX, S3_BUCKET_NAME
            s3 = _get_s3_client()
            # Kiểm tra xem file còn tồn tại ở staging/ không (nhánh KPI flow có thể đã dọn dẹp trước đó)
            file_exists = False
            try:
                s3.head_object(Bucket=S3_BUCKET_NAME, Key=s3_staging_key)
                file_exists = True
            except Exception:
                print(f"ℹ️ [Archive Cleanup] File '{s3_staging_key}' đã được xử lý và di chuyển trước đó.")

            if file_exists:
                result = archive_object(
                    s3,
                    bucket=S3_BUCKET_NAME,
                    source_key=s3_staging_key,
                    archive_prefix=ARCHIVE_PROCESSED_PREFIX,
                )
                print(
                    f"✅ [Archive Cleanup] Đã chuyển '{s3_staging_key}' sang "
                    f"'{result.archive_key}' và xác minh {result.content_length} bytes."
                )
        except Exception as ae:
            raise RuntimeError(
                f"Không thể xác minh và archive file nguồn trên Ozone: {ae}"
            ) from ae

    if kpi_result:
        return dict(kpi_result, smoke_passed=True)


# =====================================================================
# TASK 5: DYNAMIC SUPERSET PROVISIONING (BI PLANE AUTOMATION)
# =====================================================================

def provision_superset_dashboard_task(**context):
    """Tự động sinh và import dashboard Superset cho dataset vừa được đưa vào tầng Gold."""
    if validate_input(_input_conf(context))["input_type"] == API_INPUT:
        result = completed_api_result(context)
        smoke = context["ti"].xcom_pull(task_ids="join_and_smoke_test", key="return_value")
        if smoke != dict(result, smoke_passed=True):
            raise AirflowException("API dashboard requires successful shared smoke")
        if result["dataset_id"] == "kpi.cusc":
            from kpi_api_scope import require_api_scope
            scope = require_api_scope()
            if scope["mode"] == "api_main":
                from superset_kpi_api import provision
                dashboard=provision()
                return dict(result, **dashboard)
        return dict(result, imported=False, dashboard_action="NOT_CONFIGURED" if result.get("dashboard_status") == "NOT_CONFIGURED" else "USE_EXISTING")
    if context["ti"].xcom_pull(task_ids="branch_router", key="return_value") == "kpi_flow.ingest_bronze":
        result = completed_kpi_result(context)
        if context["ti"].xcom_pull(task_ids="join_and_smoke_test", key="return_value") != dict(result, smoke_passed=True):
            raise AirflowException("KPI dashboard requires successful five-table smoke")
    superset_mode = os.environ.get("UNIVERSAL_SUPERSET_MODE", "import")
    if superset_mode not in ("import", "metadata_only"):
        raise RuntimeError("Unsupported UNIVERSAL_SUPERSET_MODE")
    outputs = resolved_file_outputs(context)
    if not outputs["gold_materialized"]:
        return {"status": "NOT_APPLICABLE", "reason": "silver_only", "imported": False}
    ti = context["ti"]
    decision_file = ti.xcom_pull(task_ids="ai_semantic_profiler", key="decision_file")

    if not decision_file or not os.path.exists(decision_file):
        raise RuntimeError("Required dashboard decision file is missing")

    print(f"🎨 [Superset Task] Bắt đầu tự động tạo Dashboard trên Superset từ '{decision_file}'...")
    try:
        from superset_dynamic_provisioner import provision_dynamic_dashboard
        from ai_dataset_router import RoutingDecision

        with open(decision_file, "r", encoding="utf-8") as f:
            decision = RoutingDecision(**json.load(f))

        output_dir = Path("/opt/airflow/spark/.generated_exports")
        output_dir.mkdir(parents=True, exist_ok=True)

        result = provision_dynamic_dashboard(
            decision=decision,
            output_dir=output_dir,
            auto_import=superset_mode == "import",
            superset_url=os.environ.get("SUPERSET_URL", "http://superset:8088"),
        )
        print("✅ [Superset Task] Tự động tạo Dashboard thành công:")
        print(json.dumps(result, indent=2, ensure_ascii=False))
        # PythonOperator stores this mapping in XCom so the API can embed the
        # dashboard produced for this exact DAG run.
        return result
    except Exception as exc:
        raise RuntimeError(f"Không thể tạo dashboard Superset: {exc}") from exc


# =====================================================================
# DAG DEFINITION
# =====================================================================

with DAG(
    "universal_lakehouse_pipeline",
    default_args=default_args,
    description="Autonomous AI-Augmented Multi-Source Lakehouse Pipeline (Gemini -> Spark Iceberg -> Trino)",
    schedule_interval=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    # Spark/Iceberg jobs share one local Airflow host. Serialise uploads so
    # queued runs cannot start several memory-heavy Spark sessions at once.
    max_active_runs=1,
    tags=["lakehouse", "ai", "universal", "iceberg", "trino", "superset"],
) as dag:

    # 1. AI Profiler (Control Plane)
    ai_semantic_profiler = PythonOperator(
        task_id="ai_semantic_profiler",
        python_callable=run_ai_semantic_profiling,
        retries=3,
        retry_delay=timedelta(seconds=5),
    )

    # 2. Branch Decision
    branch_router = BranchPythonOperator(
        task_id="branch_router",
        python_callable=determine_branch,
    )

    # 3. Branch A: Legacy KPI Document Pipeline
    with TaskGroup("kpi_flow", tooltip="Xử lý tài liệu KPI CUSC (Word/PDF)") as kpi_flow:
        kpi_ingest_bronze = BashOperator(
            task_id="ingest_bronze",
            bash_command="cd /opt/airflow/spark && python spark_ingest_bronze.py --run_id {{ run_id }}",
        )
        kpi_bronze_to_silver = BashOperator(
            task_id="bronze_to_silver",
            bash_command="cd /opt/airflow/spark && python spark_bronze_to_silver.py --run_id {{ run_id }}",
        )
        kpi_gold_tasks = {
            name: PythonOperator(task_id=task, python_callable=run_kpi_command,
                op_kwargs={"phase": name}, do_xcom_push=name == "publish")
            for name, task in (("prepare", "dbt_prepare_gold"), ("build", "dbt_process_gold"),
                               ("validate", "dbt_validate_gold"), ("publish", "dbt_publish_gold"))
        }
        kpi_ingest_bronze >> kpi_bronze_to_silver >> kpi_gold_tasks["prepare"]
        kpi_gold_tasks["prepare"] >> kpi_gold_tasks["build"] >> kpi_gold_tasks["validate"] >> kpi_gold_tasks["publish"]

    # 4. Branch B: Registered Education APIs
    with TaskGroup("api_flow", tooltip="Xử lý API giáo dục đã đăng ký") as api_flow:
        api_tasks = {
            command: PythonOperator(
                task_id=api_task_id(command), python_callable=run_api_command,
                op_kwargs={"command": command}, do_xcom_push=False,
            ) for command in API_COMMANDS
        }
        ingestion_result = BranchPythonOperator(
            task_id="check_ingestion_result", python_callable=choose_ingestion_result,
        )
        no_change = PythonOperator(task_id="no_change", python_callable=record_no_change)
        api_complete = PythonOperator(
            task_id="complete", python_callable=complete_api_flow,
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        )
        api_tasks["api-preflight"] >> api_tasks["ingest-bronze"] >> ingestion_result
        ingestion_result >> [api_tasks["validate-bronze"], no_change]
        committed_commands = API_COMMANDS[2:]
        for left, right in zip(committed_commands, committed_commands[1:]):
            api_tasks[left] >> api_tasks[right]
        [api_tasks["publish-gold"], no_change] >> api_complete

    # 5. Branch C: Generic Autonomous Lakehouse (Any Dataset)
    with TaskGroup("generic_flow", tooltip="Xử lý dữ liệu đa nguồn linh hoạt (Generic Engine)") as generic_flow:
        process_dynamic = BashOperator(
            task_id="process_dynamic_silver_gold",
            env={"FILE_GOLD_MODE": "{{ dag_run.conf.get('gold_mode', 'auto') if dag_run else 'auto' }}"},
            append_env=True,
            bash_command=(
                "cd /opt/airflow/spark && "
                "python -u service_preflight.py && "
                "python -u spark_generic_dynamic_processor.py "
                '--input "{{ task_instance.xcom_pull(task_ids=\'ai_semantic_profiler\', key=\'input_path\') }}" '
                '--decision-file "{{ task_instance.xcom_pull(task_ids=\'ai_semantic_profiler\', key=\'decision_file\') }}" '
                '--run-id "{{ run_id }}"'
            ),
        )

    # 5.1 Branch D: Multi-table Airbyte relational context
    with TaskGroup("relational_flow", tooltip="Xử lý context quan hệ nhiều bảng từ Airbyte") as relational_flow:
        process_relational = BashOperator(
            task_id="process_relational_context",
            bash_command=(
                "cd /opt/airflow/spark && "
                "python spark_relational_context_processor.py "
                '--manifest "{{ task_instance.xcom_pull(task_ids=\'ai_semantic_profiler\', key=\'context_manifest\') }}" '
                '--decision-file "{{ task_instance.xcom_pull(task_ids=\'ai_semantic_profiler\', key=\'decision_file\') }}" '
                '--run-id "{{ run_id }}"'
            ),
        )

    # 6. Join & Smoke Test
    join_and_smoke_test = PythonOperator(
        task_id="join_and_smoke_test",
        python_callable=smoke_test_trino,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # 7. Dynamic Superset Dashboard Provisioner (BI Plane)
    auto_provision_superset = PythonOperator(
        task_id="auto_provision_superset",
        python_callable=provision_superset_dashboard_task,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # Wire DAG Dependencies
    ai_semantic_profiler >> branch_router
    branch_router >> [api_tasks["api-preflight"], kpi_ingest_bronze, process_dynamic, process_relational]
    [api_complete, kpi_gold_tasks["publish"], process_dynamic, process_relational] >> join_and_smoke_test
    join_and_smoke_test >> auto_provision_superset

