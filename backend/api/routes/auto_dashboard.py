"""API endpoints for rule-based automatic dashboard generation."""

from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from api.dependencies import get_current_user
from db.database import get_db
from db.models import DashboardRegistry, DashboardSpec, SourceFile, UploadHistory
from services.auto_dashboard import build_dashboard_spec, registry_scope
from services.superset_generator import SupersetClient, sync_dashboard_spec
from core.config import (
    SUPERSET_DATABASE_ID, SUPERSET_INTERNAL_URL, SUPERSET_PASSWORD, SUPERSET_USERNAME,
)


router = APIRouter()


class DashboardAnalyzeRequest(BaseModel):
    records: list[dict[str, Any]] = Field(default_factory=list, max_length=5000)
    dataset: str = "gold.kpi_chi_tiet_dashboard"
    max_charts: int = Field(default=12, ge=1, le=12)
    source_file_id: int | None = None


@router.post("/auto-dashboard/spec")
def create_dashboard_spec(
    payload: DashboardAnalyzeRequest,
    current_user=Depends(get_current_user),
    db: Session = Depends(get_db),
):
    """Analyze normalized JSON, persist a versioned spec and mark registry for sync."""
    spec = build_dashboard_spec(
        payload.records, payload.dataset, payload.max_charts, payload.source_file_id
    )
    if spec["dataset_type"] != "UNKNOWN":
        stored = DashboardSpec(
            dataset_type=spec["dataset_type"], source_file_id=payload.source_file_id,
            spec_version=spec["spec_version"], schema_fingerprint=spec["schema_fingerprint"],
            spec_json=spec, quality_score=spec["quality_score"],
        )
        db.add(stored)
        registry = db.query(DashboardRegistry).filter(
            DashboardRegistry.dataset_type == registry_scope(spec["dataset_type"], spec["schema_fingerprint"], payload.source_file_id)
        ).first()
        if not registry:
            registry = DashboardRegistry(
                dataset_type=registry_scope(spec["dataset_type"], spec["schema_fingerprint"], payload.source_file_id),
                dashboard_key=spec["dashboard_key"],
            )
            db.add(registry)
        changed = registry.schema_fingerprint != spec["schema_fingerprint"]
        registry.schema_fingerprint = spec["schema_fingerprint"]
        registry.spec_version = spec["spec_version"]
        registry.sync_status = "pending" if changed else registry.sync_status
        if payload.source_file_id:
            source = db.query(SourceFile).filter(SourceFile.id == payload.source_file_id).first()
            if source:
                source.dataset_type = spec["dataset_type"]
                source.classification_confidence = spec["classification"]["confidence"]
            events = db.query(UploadHistory).filter(UploadHistory.source_file_id == payload.source_file_id).all()
            for event in events:
                event.dashboard_key = registry.dashboard_key
                event.dashboard_status = registry.sync_status
        db.commit()
        spec["registry_action"] = "update" if changed else "reuse"
    else:
        spec["registry_action"] = "review"
    return spec


@router.get("/auto-dashboard/spec/{source_file_id}")
def get_latest_dashboard_spec(
    source_file_id: int,
    current_user=Depends(get_current_user),
    db: Session = Depends(get_db),
):
    stored = (
        db.query(DashboardSpec).filter(DashboardSpec.source_file_id == source_file_id)
        .order_by(DashboardSpec.created_at.desc()).first()
    )
    return stored.spec_json if stored else {"source_file_id": source_file_id, "status": "not_generated"}


@router.post("/auto-dashboard/sync/{source_file_id}")
def sync_dashboard(
    source_file_id: int,
    current_user=Depends(get_current_user),
    db: Session = Depends(get_db),
):
    if getattr(current_user, "role", None) != "admin":
        raise HTTPException(status_code=403, detail="Chỉ quản trị viên được đồng bộ Superset.")
    stored = (
        db.query(DashboardSpec).filter(DashboardSpec.source_file_id == source_file_id)
        .order_by(DashboardSpec.created_at.desc()).first()
    )
    if not stored:
        raise HTTPException(status_code=404, detail="Chưa có Dashboard Spec cho file này.")
    registry = db.query(DashboardRegistry).filter(
        DashboardRegistry.dataset_type == registry_scope(stored.dataset_type, stored.schema_fingerprint, source_file_id)
    ).first()
    if not registry:
        raise HTTPException(status_code=409, detail="Dashboard Registry chưa được khởi tạo.")
    try:
        result = sync_dashboard_spec(
            SupersetClient(SUPERSET_INTERNAL_URL, SUPERSET_USERNAME, SUPERSET_PASSWORD),
            stored.spec_json, registry, SUPERSET_DATABASE_ID,
        )
        events = db.query(UploadHistory).filter(UploadHistory.source_file_id == source_file_id).all()
        for event in events:
            event.dashboard_status = "ready"
            event.dashboard_key = registry.dashboard_key
        db.commit()
        return {"status": "ready", "dashboard_key": registry.dashboard_key, **result}
    except Exception as exc:
        registry.sync_status = "failed"
        registry.last_error = str(exc)
        db.commit()
        raise HTTPException(status_code=502, detail=f"Không đồng bộ được Superset: {exc}") from exc
