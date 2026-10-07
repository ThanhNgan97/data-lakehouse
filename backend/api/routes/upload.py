"""File upload, deduplication and Airflow pipeline status endpoints."""

import logging
import os
import json
from urllib.parse import quote

import requests
from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from api.dependencies import get_current_user
from core.config import (
    AIRFLOW_WEBSERVER_URL, MINIO_BUCKET_NAME, SUPERSET_PUBLIC_URL,
    SUPERSET_AUTO_SYNC, SUPERSET_DATABASE_ID, SUPERSET_INTERNAL_URL,
    SUPERSET_PASSWORD, SUPERSET_USERNAME,
)
from db.database import get_db
from db.minio_client import minio_client
from db.models import DashboardRegistry, DashboardSpec, ImportJob, SourceFile, UploadHistory, User
from services.auto_dashboard import build_dashboard_spec, registry_scope
from services.file_identity import duplicate_action, hash_stream
from services.ingestion_limits import MAX_FILE_BYTES, MAX_FILE_MB
from services.superset_generator import SupersetClient, sync_dashboard_spec

router = APIRouter()


def _dashboard_url(
    key: str | None,
    source_file_id: int | None = None,
    chart_ids: list[int] | None = None,
) -> str | None:
    if not key:
        return None
    suffix = "?standalone=3"
    if source_file_id:
        filters = {
            str(chart_id): {"source_file_id": [source_file_id]}
            for chart_id in (chart_ids or [])
        }
        suffix += f"&source_file_id={source_file_id}"
        if filters:
            suffix += f"&preselect_filters={quote(json.dumps(filters, separators=(',', ':')))}"
    return f"{SUPERSET_PUBLIC_URL.rstrip('/')}/superset/dashboard/{key}/{suffix}"


def _registry_for_source(db: Session, source: SourceFile | None) -> DashboardRegistry | None:
    if not source:
        return None
    stored = (
        db.query(DashboardSpec).filter(DashboardSpec.source_file_id == source.id)
        .order_by(DashboardSpec.created_at.desc()).first()
    )
    if stored:
        scope = registry_scope(stored.dataset_type, stored.schema_fingerprint, source.id)
        registry = db.query(DashboardRegistry).filter(DashboardRegistry.dataset_type == scope).first()
        if registry:
            return registry
    return db.query(DashboardRegistry).filter(DashboardRegistry.dataset_type == source.dataset_type).first()


def _registry_chart_ids(registry: DashboardRegistry | None) -> list[int]:
    return list(((registry.resources or {}).get("charts") or {}).values()) if registry else []


def _filter_options_for_source(db: Session, source_file_id: int) -> dict[str, list]:
    stored = (
        db.query(DashboardSpec).filter(DashboardSpec.source_file_id == source_file_id)
        .order_by(DashboardSpec.created_at.desc()).first()
    )
    if not stored:
        return {}
    spec = stored.spec_json or {}
    allowed = set(spec.get("filters", [])) | {"quy_danh_gia", "thoi_gian_kpi"}
    options = {}
    for field in spec.get("fields", []):
        name = field.get("name")
        if name not in allowed:
            continue
        values = [item.get("value") for item in field.get("top_values", []) if item.get("value") is not None]
        if values:
            options[name] = values
    return options


@router.get("/")
def read_root():
    return {"message": "Welcome to the Lakehouse API!"}


def _ensure_dashboard_spec(db: Session, event: UploadHistory, records: list[dict]) -> None:
    if not event.source_file_id or not records:
        return
    existing = db.query(DashboardSpec).filter(DashboardSpec.source_file_id == event.source_file_id).first()
    if existing:
        return
    spec = build_dashboard_spec(records, source_file_id=event.source_file_id)
    if spec["dataset_type"] == "UNKNOWN":
        event.dashboard_status = "requires_review"
        return
    db.add(DashboardSpec(
        dataset_type=spec["dataset_type"], source_file_id=event.source_file_id,
        spec_version=spec["spec_version"], schema_fingerprint=spec["schema_fingerprint"],
        spec_json=spec, quality_score=spec["quality_score"],
    ))
    scope = registry_scope(spec["dataset_type"], spec["schema_fingerprint"], event.source_file_id)
    registry = db.query(DashboardRegistry).filter(DashboardRegistry.dataset_type == scope).first()
    if not registry:
        registry = DashboardRegistry(dataset_type=scope, dashboard_key=spec["dashboard_key"])
        db.add(registry)
    if registry.schema_fingerprint != spec["schema_fingerprint"]:
        registry.schema_fingerprint = spec["schema_fingerprint"]
        registry.spec_version = spec["spec_version"]
        registry.sync_status = "pending"
    source = db.query(SourceFile).filter(SourceFile.id == event.source_file_id).first()
    if source:
        source.dataset_type = spec["dataset_type"]
        source.classification_confidence = spec["classification"]["confidence"]
    event.dashboard_key = registry.dashboard_key
    event.dashboard_status = "spec_ready"
    if SUPERSET_AUTO_SYNC:
        try:
            sync_dashboard_spec(
                SupersetClient(SUPERSET_INTERNAL_URL, SUPERSET_USERNAME, SUPERSET_PASSWORD),
                spec, registry, SUPERSET_DATABASE_ID,
            )
            event.dashboard_status = "ready"
        except Exception as exc:
            registry.sync_status = "failed"
            registry.last_error = str(exc)
            event.dashboard_status = "failed"


async def ingest_file(
    file: UploadFile = File(...),
    force_reprocess: bool = Form(False),
    current_user=Depends(get_current_user),
    db: Session = Depends(get_db),
):
    """Store one unique payload and start one isolated Airflow run."""
    user_id = current_user.id if hasattr(current_user, "id") else current_user.get("id")
    safe_filename = os.path.basename(file.filename or "upload.bin").replace("\\", "_").replace("/", "_")
    source_file = None
    try:
        checksum, file_size = hash_stream(file.file)
        if file_size > MAX_FILE_BYTES:
            raise HTTPException(
                status_code=413,
                detail=f"File vượt giới hạn {MAX_FILE_MB} MB.",
            )
        source_file = db.query(SourceFile).filter(SourceFile.checksum_sha256 == checksum).first()
        action = duplicate_action(source_file.processing_status if source_file else None, force_reprocess)
        if source_file and action == "already_processed":
            registry = _registry_for_source(db, source_file)
            event = UploadHistory(
                user_id=user_id, source_file_id=source_file.id, filename=safe_filename,
                file_size_bytes=file_size, file_type=file.content_type,
                s3_path=source_file.storage_path or "", status="Already processed",
                pipeline_status="already_processed", dashboard_status="ready" if registry else "pending",
                dashboard_key=registry.dashboard_key if registry else None,
                metadata_info={"checksum_sha256": checksum, "duplicate": True},
            )
            db.add(event)
            db.commit()
            db.refresh(event)
            return {
                "status": "already_processed", "upload_id": event.id,
                "source_file_id": source_file.id, "dataset_type": source_file.dataset_type,
                "dashboard_key": registry.dashboard_key if registry else None,
                "dashboard_url": _dashboard_url(
                    registry.dashboard_key if registry else None,
                    source_file.id,
                    _registry_chart_ids(registry),
                ),
                "message": "Nội dung file này đã được xử lý trước đó.",
            }

        if source_file and action == "already_processing":
            event = UploadHistory(
                user_id=user_id, source_file_id=source_file.id, filename=safe_filename,
                file_size_bytes=file_size, file_type=file.content_type,
                s3_path=source_file.storage_path or "", status="Already processing",
                pipeline_status="already_processing", dashboard_status="pending",
                metadata_info={"checksum_sha256": checksum, "duplicate": True},
            )
            db.add(event)
            db.commit()
            db.refresh(event)
            return {
                "status": "already_processing", "upload_id": event.id,
                "source_file_id": source_file.id,
                "message": "File này đang được xử lý trong một pipeline khác.",
            }

        if not source_file:
            inserted_here = True
            source_file = SourceFile(
                checksum_sha256=checksum, original_filename=safe_filename,
                file_size_bytes=file_size, mime_type=file.content_type,
                dataset_type="UNKNOWN", processing_status="pending",
            )
            db.add(source_file)
            try:
                db.commit()
            except IntegrityError:
                db.rollback()
                source_file = db.query(SourceFile).filter(SourceFile.checksum_sha256 == checksum).one()
                inserted_here = False
            db.refresh(source_file)
            if not inserted_here and source_file.processing_status in {"pending", "uploaded", "running"}:
                event = UploadHistory(
                    user_id=user_id, source_file_id=source_file.id, filename=safe_filename,
                    file_size_bytes=file_size, file_type=file.content_type,
                    s3_path=source_file.storage_path or "", status="Already processing",
                    pipeline_status="already_processing", dashboard_status="pending",
                    metadata_info={"checksum_sha256": checksum, "duplicate": True},
                )
                db.add(event)
                db.commit()
                db.refresh(event)
                return {
                    "status": "already_processing", "upload_id": event.id,
                    "source_file_id": source_file.id,
                    "message": "File này đang được xử lý trong một pipeline khác.",
                }

        object_name = f"staging/{source_file.id}/{checksum[:12]}/{safe_filename}"
        minio_client.put_object(bucket_name=MINIO_BUCKET_NAME, object_name=object_name, data=file.file, length=file_size)
        source_file.storage_path = object_name
        source_file.processing_status = "uploaded"
        event = UploadHistory(
            user_id=user_id, source_file_id=source_file.id, filename=safe_filename,
            file_size_bytes=file_size, file_type=file.content_type, s3_path=object_name,
            metadata_info={
                "source": "api", "bucket": MINIO_BUCKET_NAME,
                "checksum_sha256": checksum, "force_reprocess": force_reprocess,
            },
            status="Uploaded", pipeline_status="pending", dashboard_status="pending",
        )
        db.add(event)
        db.commit()
        db.refresh(event)

        airflow_url = f"{AIRFLOW_WEBSERVER_URL}/api/v1/dags/lakehouse_pipeline/dagRuns"
        dag_run_id = None
        try:
            response = requests.post(
                airflow_url,
                json={"conf": {"source_file_id": source_file.id, "upload_id": event.id,
                      "object_key": object_name, "checksum_sha256": checksum}},
                auth=("airflow", "airflow"), timeout=5,
            )
            if response.status_code in (200, 201):
                dag_run_id = response.json().get("dag_run_id")
                event.dag_run_id = dag_run_id
                event.pipeline_status = "running"
                source_file.processing_status = "running"
            else:
                event.pipeline_status = "trigger_failed"
                source_file.processing_status = "failed"
                logging.warning("Airflow trigger failed [%s]: %s", response.status_code, response.text)
        except Exception as exc:
            event.pipeline_status = "unreachable"
            source_file.processing_status = "failed"
            logging.error("Unable to trigger Airflow: %s", exc)
        db.commit()
        return {
            "status": "processing", "upload_id": event.id, "source_file_id": source_file.id,
            "force_reprocess": force_reprocess,
            "checksum_sha256": checksum, "dag_run_id": dag_run_id,
            "message": f"Đã tải file {safe_filename} và kích hoạt pipeline.",
        }
    except HTTPException:
        db.rollback()
        raise
    except Exception as exc:
        db.rollback()
        if source_file and source_file.id:
            failed_source = db.query(SourceFile).filter(SourceFile.id == source_file.id).first()
            if failed_source and failed_source.processing_status != "success":
                failed_source.processing_status = "failed"
                db.commit()
        raise HTTPException(status_code=500, detail=f"Lỗi tải file: {exc}") from exc


@router.post("/upload")
@router.post("/upload/")
async def upload_file(
    file: UploadFile = File(...),
    force_reprocess: bool = Form(False),
    current_user=Depends(get_current_user),
    db: Session = Depends(get_db),
):
    """Upload adapter: create one import job and use shared file ingestion."""
    user_id = current_user.id if hasattr(current_user, "id") else current_user.get("id")
    job = ImportJob(
        input_type="UPLOAD", provider="browser", status="running", discovered_count=1,
        accepted_count=1, created_by=user_id,
    )
    db.add(job)
    db.commit()
    db.refresh(job)
    try:
        result = await ingest_file(file, force_reprocess, current_user, db)
        event = db.query(UploadHistory).filter(UploadHistory.id == result.get("upload_id")).first()
        if event:
            event.import_job_id = job.id
            event.metadata_info = {
                **(event.metadata_info or {}), "ingestion_method": "UPLOAD",
                "provider": "browser", "import_job_id": job.id,
            }
        job.status = "processing" if result.get("status") == "processing" else result.get("status", "completed")
        job.success_count = int(result.get("status") == "already_processed")
        db.commit()
        return {**result, "import_job_id": job.id}
    except Exception:
        db.rollback()
        failed_job = db.query(ImportJob).filter(ImportJob.id == job.id).first()
        if failed_job:
            failed_job.status = "failed"
            failed_job.failed_count = 1
            db.commit()
        raise


@router.get("/upload/history")
async def get_upload_history(limit: int = 100, db: Session = Depends(get_db), current_user=Depends(get_current_user)):
    try:
        histories = db.query(UploadHistory).join(User, UploadHistory.user_id == User.id).order_by(UploadHistory.uploaded_at.desc()).limit(limit)
        result = []
        for record in histories:
            item = record.to_dict()
            if record.dashboard_key and record.source_file_id:
                source = db.query(SourceFile).filter(SourceFile.id == record.source_file_id).first()
                registry = _registry_for_source(db, source)
                chart_ids = _registry_chart_ids(registry)
                item["dashboard_url"] = _dashboard_url(record.dashboard_key, record.source_file_id, chart_ids)
                item["dashboard_all_url"] = _dashboard_url(record.dashboard_key)
                item["filter_options"] = _filter_options_for_source(db, record.source_file_id)
            result.append(item)
        return result
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Lỗi lấy lịch sử: {exc}") from exc


@router.get("/upload/pipeline-status/{dag_run_id}")
async def get_pipeline_status(dag_run_id: str, db: Session = Depends(get_db), current_user=Depends(get_current_user)):
    airflow_base = f"{AIRFLOW_WEBSERVER_URL}/api/v1/dags/lakehouse_pipeline/dagRuns/{dag_run_id}"
    try:
        dag_response = requests.get(airflow_base, auth=("airflow", "airflow"), timeout=5)
        state = dag_response.json().get("state", "unknown") if dag_response.status_code == 200 else "unknown"
        task_response = requests.get(f"{airflow_base}/taskInstances", auth=("airflow", "airflow"), timeout=5)
        tasks = [{"task_id": t.get("task_id"), "state": t.get("state"), "start_date": t.get("start_date"), "end_date": t.get("end_date")} for t in task_response.json().get("task_instances", [])] if task_response.status_code == 200 else []
        event = db.query(UploadHistory).filter(UploadHistory.dag_run_id == dag_run_id).first()
        error_message = None
        parsed_data = None
        if event:
            metadata = event.metadata_info or {}
            if event.pipeline_status == "failed":
                state = "failed"
                error_message = metadata.get("error_message")
                if event.source_file_id:
                    failed_source = db.query(SourceFile).filter(SourceFile.id == event.source_file_id).first()
                    if failed_source:
                        failed_source.processing_status = "failed"
            elif state != "unknown":
                event.pipeline_status = state
            parsed_data = metadata.get("parsed_data")
            if state == "success" and event.source_file_id:
                source_file = db.query(SourceFile).filter(SourceFile.id == event.source_file_id).first()
                if source_file:
                    source_file.processing_status = "success"
                _ensure_dashboard_spec(db, event, parsed_data or [])
            if event.import_job_id and state in {"success", "failed"}:
                import_job = db.query(ImportJob).filter(ImportJob.id == event.import_job_id).first()
                if import_job:
                    import_job.status = state
                    import_job.success_count = int(state == "success")
                    import_job.failed_count = int(state == "failed")
            db.commit()
        source = db.query(SourceFile).filter(SourceFile.id == event.source_file_id).first() if event else None
        registry = _registry_for_source(db, source)
        return {
            "dag_run_id": dag_run_id, "state": state, "tasks": tasks,
            "error_message": error_message, "parsed_data": parsed_data,
            "upload_id": event.id if event else None, "source_file_id": event.source_file_id if event else None,
            "dashboard_status": event.dashboard_status if event else None,
            "dashboard_key": event.dashboard_key if event else None,
            "dashboard_all_url": _dashboard_url(event.dashboard_key if event else None),
            "filename": event.filename if event else None,
            "dashboard_url": _dashboard_url(
                event.dashboard_key if event else None,
                event.source_file_id if event else None,
                _registry_chart_ids(registry),
            ),
        }
    except Exception as exc:
        return {"state": "unreachable", "error": str(exc), "tasks": []}
