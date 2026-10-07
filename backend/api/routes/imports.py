"""Two-phase URL discovery/import endpoints converging on the upload pipeline."""

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, HttpUrl
from sqlalchemy.orm import Session
from starlette.datastructures import UploadFile

from api.dependencies import get_current_user
from api.routes.upload import ingest_file
from db.database import get_db
from db.models import ImportJob, UploadHistory
from services.url_source import SourceUrlError, discover_direct_file, download_direct_file

router = APIRouter()


class UrlRequest(BaseModel):
    url: HttpUrl
    recursive: bool = False


def _user_id(user):
    return user.id if hasattr(user, "id") else user.get("id")


@router.post("/imports/url/scan")
def scan_url(payload: UrlRequest, current_user=Depends(get_current_user)):
    del current_user
    try:
        candidate = discover_direct_file(str(payload.url))
    except SourceUrlError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {
        "source_type": "DIRECT_FILE",
        "provider": candidate.provider,
        "discovered_count": 1,
        "accepted_count": int(candidate.supported),
        "files": [candidate.to_dict()],
        "recursive": payload.recursive,
    }


@router.post("/imports/url")
async def import_url(payload: UrlRequest, current_user=Depends(get_current_user), db: Session = Depends(get_db)):
    job = None
    try:
        candidate = discover_direct_file(str(payload.url))
        if not candidate.supported:
            raise SourceUrlError(candidate.reason or "File không được hỗ trợ.")
        job = ImportJob(
            input_type="URL", source_url=candidate.source_url, provider=candidate.provider,
            recursive=payload.recursive, status="running", discovered_count=1,
            accepted_count=1, created_by=_user_id(current_user), started_at=datetime.now(timezone.utc),
        )
        db.add(job)
        db.commit()
        db.refresh(job)
        stream, content_type = download_direct_file(candidate)
        try:
            result = await ingest_file(
                file=UploadFile(filename=candidate.name, file=stream, headers={"content-type": content_type or ""}),
                force_reprocess=False, current_user=current_user, db=db,
            )
        finally:
            stream.close()
        event = db.query(UploadHistory).filter(UploadHistory.id == result.get("upload_id")).first()
        if event:
            event.import_job_id = job.id
            event.metadata_info = {
                **(event.metadata_info or {}), "ingestion_method": "URL",
                "source_url": candidate.source_url, "provider": candidate.provider,
                "discovered_path": candidate.path, "import_job_id": job.id,
            }
        job.status = "processing" if result.get("status") == "processing" else result.get("status", "completed")
        job.success_count = int(result.get("status") == "already_processed")
        db.commit()
        return {**result, "import_job_id": job.id}
    except SourceUrlError as exc:
        if job is not None:
            db.rollback()
            failed_job = db.query(ImportJob).filter(ImportJob.id == job.id).first()
            if failed_job:
                failed_job.status = "failed"
                failed_job.failed_count = 1
                failed_job.completed_at = datetime.now(timezone.utc)
                db.commit()
        raise HTTPException(status_code=422, detail=str(exc)) from exc
