"""Admin-owned drafts and read-only previews for API model registration."""

import json
import re
from typing import Annotated, Literal
from urllib.parse import urlsplit

import yaml
from fastapi import APIRouter, Depends, HTTPException
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field, StringConstraints
from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from api.dependencies import get_current_active_admin
from api.model_sampling import claim_sample_slot, sample_source
from api.model_release import artifact_for_preview, deployment_configured, evaluate_rows, submit_deployment
from api.routes.api_sources import _admin_registry, _assert_api_source_idle, _stored_bearer_token, _user_id
from db.database import get_db
from db.models import ApiModelDraft, ApiModelDraftCheck, ApiModelRelease, ApiSource
from lakehouse.api_models import bundle_checksum, model_checksum

class DraftRoute(APIRoute):
    def get_route_handler(self):
        handle = super().get_route_handler()

        async def validate_without_echo(request):
            try:
                return await handle(request)
            except RequestValidationError as exc:
                details = [
                    {
                        "loc": error["loc"][:-1] if error["type"] == "extra_forbidden" else error["loc"],
                        "msg": "Trường không được hỗ trợ." if error["type"] == "extra_forbidden"
                        else "Giá trị không đúng định dạng.",
                    }
                    for error in exc.errors()
                ]
                raise HTTPException(422, details) from None

        return validate_without_echo


router = APIRouter(prefix="/admin/api-models", route_class=DraftRoute)
Name = Annotated[str, StringConstraints(max_length=96, pattern=r"^(?:[A-Za-z_][A-Za-z0-9_]*)?$")]
SparkType = Literal["string", "integer", "long", "double", "boolean", "timestamp"]
Pagination = Literal["none", "cursor", "page", "offset"]
Layer = Literal["bronze", "silver", "gold"]
JSON_TYPES = {"string": "string", "timestamp": "string", "integer": "integer", "long": "integer",
              "double": "number", "boolean": "boolean"}
RESERVED_FIELDS = {"_batch_id", "_record_checksum", "rejection_reason"}


class StrictPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")


class FieldMapping(StrictPayload):
    source: Name
    target: Name = ""
    spark_type: SparkType | None = None
    observed_type: Literal["unknown", "string", "integer", "number", "boolean", "object",
                           "array", "mixed", "null-only"] = "unknown"
    included: bool = False
    required: bool = False
    nullable: bool = True


class DraftConfiguration(StrictPayload):
    source_id: int | None = Field(default=None, gt=0)
    records_path: str | None = Field(default=None, max_length=256, pattern=r"^[A-Za-z0-9_.]*$")
    pagination_mode: Pagination = "none"
    fields: list[FieldMapping] = Field(default_factory=list, max_length=100)
    layer: Layer = "bronze"
    record_id_field: Name = ""
    updated_at_field: Name = ""
    business_key: Name = ""
    gold_template_version: str | None = Field(default=None, max_length=40)


class DraftPayload(StrictPayload):
    dataset_id: str = Field(default="", max_length=96, pattern=r"^(?:[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*)?$")
    base_version: str | None = Field(default=None, max_length=40)
    proposed_version: str = Field(default="", max_length=40, pattern=r"^(?:(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*))?$")
    configuration: DraftConfiguration


class DraftUpdate(DraftPayload):
    revision: int = Field(ge=1)


class SampleOptions(StrictPayload):
    records_path: str | None = Field(default=None, max_length=256, pattern=r"^[A-Za-z0-9_.]*$")
    pagination_mode: Pagination = "none"


class SamplePayload(SampleOptions):
    source_id: int = Field(gt=0)


class TemporaryConnection(StrictPayload):
    url: str = Field(min_length=1, max_length=8192, repr=False)
    bearer_token: str | None = Field(default=None, max_length=16384, repr=False)


class TemporarySample(SampleOptions):
    connection: TemporaryConnection


def owned_source(db, user_id, source_id):
    source = db.query(ApiSource).filter(ApiSource.id == source_id, ApiSource.user_id == user_id).first()
    if source is None:
        raise HTTPException(404, "Không tìm thấy nguồn API trong tài khoản này.")
    return source


def owned_draft(db, user_id, draft_id):
    draft = db.query(ApiModelDraft).filter(ApiModelDraft.id == draft_id, ApiModelDraft.user_id == user_id).first()
    if draft is None:
        raise HTTPException(404, "Không tìm thấy bản nháp.")
    return draft


def draft_data(draft):
    return {
        "id": draft.id, "dataset_id": draft.dataset_id, "base_version": draft.base_version,
        "proposed_version": draft.proposed_version, "revision": draft.revision,
        "configuration": draft.configuration, "created_at": draft.created_at, "updated_at": draft.updated_at,
    }


def validate_payload(db, user_id, payload):
    if payload.configuration.source_id is not None:
        owned_source(db, user_id, payload.configuration.source_id)
    registry = _admin_registry()
    if payload.base_version and (payload.dataset_id, payload.base_version) not in registry:
        raise HTTPException(422, "Phiên bản gốc không có trong registry.")
    return registry


def build_preview(payload, registry):
    config = payload.configuration
    errors = []
    missing = []
    if any(not field.source for field in config.fields):
        errors.append("Tên trường nguồn là bắt buộc.")
    if len({field.source for field in config.fields}) != len(config.fields):
        errors.append("Tên trường nguồn bị trùng.")

    properties = {}
    required = []
    for field in config.fields:
        if not field.source or (config.layer != "bronze" and not field.included):
            continue
        definition = {}
        if field.spark_type:
            json_type = JSON_TYPES[field.spark_type]
            definition["type"] = [json_type, "null"] if field.nullable else json_type
            if field.spark_type == "timestamp":
                definition["format"] = "date-time"
        properties[field.source] = definition
        if field.required:
            required.append(field.source)
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object", "properties": properties, "required": required,
    }
    if config.layer == "bronze":
        return {"errors": errors, "missing": missing, "templates": [], "yaml": None,
                "json_schema": schema, "destination": "bronze/api/unregistered/"}

    if not payload.dataset_id or not payload.proposed_version:
        errors.append("Nhập dataset và phiên bản đề xuất.")
    if (payload.dataset_id, payload.proposed_version) in registry:
        errors.append("Phiên bản đã tồn tại trong registry.")
    included = [field for field in config.fields if field.included]
    if not included or any(not field.target or not field.spark_type or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", field.source)
                           for field in included):
        errors.append("Xác nhận tên và kiểu cho từng trường đưa vào xử lý.")
    source_fields = {field.source: field for field in included}
    if len({field.source.lower() for field in included}) != len(included):
        errors.append("Các trường runtime phải khác nhau khi bỏ phân biệt hoa thường.")
    targets = {field.target.lower() for field in included}
    if len(targets) != len(included) or targets & RESERVED_FIELDS or set(source_fields).intersection(RESERVED_FIELDS):
        errors.append("Tên cột đích trùng hoặc được runtime dành riêng.")
    if any(field.target.lower() != field.source.lower() for field in included):
        errors.append("Processor Silver snapshot hiện dùng tên trường nguồn viết thường làm cột vật lý.")
    record_id = source_fields.get(config.record_id_field)
    updated_at = source_fields.get(config.updated_at_field)
    if not record_id or record_id.nullable or not record_id.required:
        errors.append("Chọn record ID bắt buộc và không nullable theo contract hiện tại.")
    if not updated_at or updated_at.spark_type != "timestamp" or updated_at.nullable or not updated_at.required:
        errors.append("Chọn trường cập nhật kiểu timestamp, bắt buộc và không nullable.")
    if config.business_key not in {field.target for field in included if not field.nullable and field.required}:
        errors.append("Chọn khóa nghiệp vụ đã xác nhận cho runtime Silver hiện tại.")

    fields = [{"name": field.source, "type": field.spark_type, "nullable": field.nullable} for field in included]
    mapping = {field.source: field.target for field in included}
    candidates = {
        version: model for (dataset, version), model in registry.items()
        if dataset == payload.dataset_id and model.definition.get("dbt_selector")
        and model.definition.get("gold_table") and model.definition.get("gx_contract_version")
        and fields == model.definition.get("fields") and mapping == model.definition.get("source_to_canonical")
        and config.record_id_field == model.definition.get("record_id_field")
        and config.updated_at_field == model.definition.get("source_updated_at_field")
        and [config.business_key] == model.definition.get("business_key")
    }
    templates = [{"version": version, "destination": candidate.definition["gold_table"]}
                 for version, candidate in sorted(candidates.items())]
    model = None
    destination = None
    if not errors:
        namespace, table = payload.dataset_id.split(".")
        table = f"{namespace}_{table}"
        destination = f"lakehouse.silver.{table}"
        if config.layer == "gold":
            template = candidates.get(config.gold_template_version)
            if template is None:
                missing.append("Chọn mẫu Gold khớp chính xác contract đã triển khai.")
            else:
                model = template.definition
                destination = model["gold_table"]
                try:
                    schema = json.loads(
                        (template.path.parent / model["json_schema_path"]).read_text(encoding="utf-8")
                    )
                except (OSError, ValueError):
                    raise HTTPException(503, "Không thể đọc JSON Schema của mẫu Gold.")
        else:
            model = {
                "bronze_prefix": f"bronze/api/{namespace}/{payload.dataset_id.split('.')[1]}/",
                "record_id_field": config.record_id_field, "source_updated_at_field": config.updated_at_field,
                "sample_validation_fields": [config.record_id_field, config.updated_at_field],
                "business_key": [config.business_key], "silver_table": destination,
                "quarantine_table": f"{destination}_quarantine", "fields": fields,
                "source_to_canonical": mapping, "silver_kubernetes": True,
                "silver_initializer": "spark_student_course_results_to_silver:initialize_silver",
                "silver_processor": "spark_stdsv_to_silver:prepare_snapshot",
            }
            schema = {
                "$schema": schema["$schema"], "type": "object",
                "required": ["source_system", "dataset", "schema_version", "generated_at", "data"],
                "properties": {
                    "source_system": {"type": "string"},
                    "dataset": {"const": payload.dataset_id},
                    "schema_version": {"const": payload.proposed_version},
                    "generated_at": {"type": "string", "format": "date-time"},
                    "data": {"type": "array", "items": schema},
                },
            }
            missing.append("Cần xác nhận cấu hình GX và đích Silver ở bước kiểm thử trước khi phát hành.")
    artifact = None if model is None else {
        **model, "dataset_id": payload.dataset_id, "model_version": payload.proposed_version,
        "schema_version": model.get("schema_version", payload.proposed_version),
        "json_schema_path": f"{payload.dataset_id}.{payload.proposed_version}.schema.json",
    }
    return {"errors": errors, "missing": missing, "templates": templates, "destination": destination,
            "yaml": yaml.safe_dump(artifact, sort_keys=False) if artifact else None, "json_schema": schema}


@router.get("/drafts")
def list_drafts(user=Depends(get_current_active_admin), db: Session = Depends(get_db)):
    rows = db.query(ApiModelDraft).filter(ApiModelDraft.user_id == _user_id(user)).order_by(
        ApiModelDraft.updated_at.desc(), ApiModelDraft.id.desc()).limit(100).all()
    return [draft_data(draft) for draft in rows]


@router.post("/drafts", status_code=201)
def create_draft(payload: DraftPayload, user=Depends(get_current_active_admin), db: Session = Depends(get_db)):
    user_id = _user_id(user)
    validate_payload(db, user_id, payload)
    draft = ApiModelDraft(user_id=user_id, **payload.model_dump())
    db.add(draft)
    db.commit()
    db.refresh(draft)
    return draft_data(draft)


@router.get("/drafts/{draft_id}")
def get_draft(draft_id: int, user=Depends(get_current_active_admin), db: Session = Depends(get_db)):
    return draft_data(owned_draft(db, _user_id(user), draft_id))


@router.patch("/drafts/{draft_id}")
def update_draft(draft_id: int, payload: DraftUpdate, user=Depends(get_current_active_admin), db: Session = Depends(get_db)):
    user_id = _user_id(user)
    draft = owned_draft(db, user_id, draft_id)
    validate_payload(db, user_id, payload)
    result = db.execute(update(ApiModelDraft).where(
        ApiModelDraft.id == draft_id, ApiModelDraft.user_id == user_id, ApiModelDraft.revision == payload.revision,
    ).values(**payload.model_dump(exclude={"revision"}), revision=payload.revision + 1))
    if result.rowcount != 1:
        raise HTTPException(409, "Bản nháp đã thay đổi. Tải bản mới nhất trước khi lưu lại.")
    db.commit()
    db.refresh(draft)
    return draft_data(draft)


@router.post("/draft-preview")
def preview_draft(payload: DraftPayload, user=Depends(get_current_active_admin), db: Session = Depends(get_db)):
    return build_preview(payload, validate_payload(db, _user_id(user), payload))


@router.post("/draft-sample")
def draft_sample(payload: SamplePayload | TemporarySample, user=Depends(get_current_active_admin), db: Session = Depends(get_db)):
    user_id = _user_id(user)
    if isinstance(payload, TemporarySample):
        url, token = payload.connection.url, payload.connection.bearer_token
    else:
        source = owned_source(db, user_id, payload.source_id)
        url, token = source.url, source_token(source)
    claim_sample_slot(user_id)
    return sample_source(url, token, payload.pagination_mode, payload.records_path)


class RevisionRequest(StrictPayload):
    revision: int = Field(ge=1)


class CheckRequest(RevisionRequest):
    connection: TemporaryConnection | None = None


class ApplyRequest(StrictPayload):
    source_id: int = Field(gt=0)
    expected_dataset: str | None = Field(max_length=255)
    expected_version: str | None = Field(max_length=255)


def configuration_for(draft):
    return DraftPayload.model_validate({
        "dataset_id": draft.dataset_id, "base_version": draft.base_version,
        "proposed_version": draft.proposed_version, "configuration": draft.configuration,
    })


def check_data(check):
    report = {name: value for name, value in check.report.items() if name != "source_fingerprint"}
    return {"id": check.id, "revision": check.revision, "report": report, "created_at": check.created_at}


def release_data(release):
    return {"id": release.id, "revision": release.revision, "status": release.status,
            "dataset_id": release.dataset_id, "model_version": release.model_version, "git_commit": release.git_commit}


def source_token(source):
    if source.auth_type == "none":
        return None
    token = _stored_bearer_token(source)
    if not token:
        raise HTTPException(422, "Nguồn cần xác thực lại.")
    return token


def source_fingerprint(source):
    return bundle_checksum({"id": source.id, "url": source.url, "auth_type": source.auth_type,
                            "credential": source.credential_ciphertext}, {})


def latest_check(db, draft_id, revision):
    return db.query(ApiModelDraftCheck).filter_by(draft_id=draft_id, revision=revision).order_by(
        ApiModelDraftCheck.id.desc()).first()


@router.get("/drafts/{draft_id}/checks")
def list_checks(draft_id: int, user=Depends(get_current_active_admin), db: Session = Depends(get_db)):
    draft = owned_draft(db, _user_id(user), draft_id)
    checks = db.query(ApiModelDraftCheck).filter(ApiModelDraftCheck.draft_id == draft.id).order_by(
        ApiModelDraftCheck.id.desc()).limit(20).all()
    release = db.query(ApiModelRelease).filter(ApiModelRelease.draft_id == draft.id,
                                             ApiModelRelease.revision == draft.revision).first()
    return {"checks": [check_data(check) for check in checks],
            "deployment_configured": deployment_configured(), "release": release_data(release) if release else None}


@router.post("/drafts/{draft_id}/checks", status_code=201)
def run_check(draft_id: int, request: CheckRequest, user=Depends(get_current_active_admin), db: Session = Depends(get_db)):
    user_id = _user_id(user)
    draft = owned_draft(db, user_id, draft_id)
    if request.revision != draft.revision:
        raise HTTPException(409, "Bản nháp đã đổi revision.")
    payload = configuration_for(draft)
    config = payload.configuration
    preview = build_preview(payload, _admin_registry())
    artifact = artifact_for_preview(preview)
    report = {"scope": "sample", "checks": preview["errors"] + preview["missing"],
              "total": 0, "valid": 0, "invalid": 0, "issues": [], "sample": [], "status": "failed"}
    if not preview["errors"]:
        if config.source_id is None:
            if not request.connection:
                raise HTTPException(422, "Nhập lại URL và thông tin xác thực để kiểm tra mẫu.")
            url, token = request.connection.url, request.connection.bearer_token
            report["temporary_connection"] = True
        else:
            if request.connection:
                raise HTTPException(422, "Bản nháp đã liên kết với nguồn API.")
            source = owned_source(db, user_id, config.source_id)
            url, token = source.url, source_token(source)
            report["source_fingerprint"] = source_fingerprint(source)
        claim_sample_slot(user_id)
        try:
            sample = sample_source(url, token, config.pagination_mode, config.records_path,
                                   inspect_rows=lambda rows: evaluate_rows(rows, preview, config))
            report.update(sample["validation"], sample=sample["sample"])
            if not report["total"]:
                report["checks"].append("Chưa có bản ghi trong đường dẫn đã chọn.")
            elif report["invalid"] == 0 and not report["checks"]:
                report["status"] = "passed"
        except HTTPException as exc:
            report["checks"].append(exc.detail)
    check = ApiModelDraftCheck(
        draft_id=draft.id, revision=request.revision, report=report,
        checksum=artifact["checksum"] if artifact else bundle_checksum(payload.model_dump(), {}),
    )
    db.add(check)
    db.commit()
    db.refresh(check)
    return check_data(check)


@router.post("/drafts/{draft_id}/release")
def publish_draft(draft_id: int, request: RevisionRequest, user=Depends(get_current_active_admin), db: Session = Depends(get_db)):
    user_id = _user_id(user)
    draft = db.query(ApiModelDraft).filter_by(id=draft_id, user_id=user_id).with_for_update().first()
    if draft is None:
        raise HTTPException(404, "Không tìm thấy bản nháp.")
    if request.revision != draft.revision:
        raise HTTPException(409, "Bản nháp đã đổi revision.")
    if not deployment_configured():
        raise HTTPException(503, "Chưa cấu hình dịch vụ phát hành.")
    release = db.query(ApiModelRelease).filter_by(dataset_id=draft.dataset_id, model_version=draft.proposed_version).first()
    if release is not None and (release.draft_id != draft.id or release.revision != request.revision):
        raise HTTPException(409, "Phiên bản này đã có yêu cầu phát hành khác.")
    if release is None:
        payload = configuration_for(draft)
        preview = build_preview(payload, _admin_registry())
        artifact = artifact_for_preview(preview)
        check = latest_check(db, draft.id, draft.revision)
        if (not artifact or preview["errors"] or preview["missing"] or not check
                or check.report["status"] != "passed" or check.checksum != artifact["checksum"]):
            raise HTTPException(422, "Cần cấu hình đủ và lần kiểm thử đạt trên đúng revision.")
        if payload.configuration.source_id is not None:
            source = owned_source(db, user_id, payload.configuration.source_id)
            if source_fingerprint(source) != check.report.get("source_fingerprint"):
                raise HTTPException(409, "Nguồn đã đổi cấu hình xác thực hoặc URL. Hãy chạy thử lại.")
        elif not check.report.get("temporary_connection"):
            raise HTTPException(409, "Cần kiểm tra lại mẫu cho mô hình chưa liên kết nguồn.")
        release = ApiModelRelease(draft_id=draft.id, revision=draft.revision, dataset_id=draft.dataset_id,
                                  model_version=draft.proposed_version, checksum=artifact["checksum"], artifact=artifact)
        db.add(release)
        try:
            db.commit()
        except IntegrityError:
            db.rollback()
            raise HTTPException(409, "Yêu cầu đồng thời. Tải lại để kiểm tra phiên bản.")
        db.refresh(release)
    if release.status != "published":
        db.commit()  # Release the database lock before waiting for deployment.
        commit = submit_deployment(release)
        if commit:
            release.status = "published"
            release.git_commit = commit
            db.commit()
            db.refresh(release)
    return release_data(release)


def definition_contract(definition):
    return {key: value for key, value in definition.items()
            if key not in {"model_version", "json_schema_path", "portal_release"}}


@router.post("/releases/{release_id}/apply")
def apply_release(release_id: int, request: ApplyRequest, user=Depends(get_current_active_admin), db: Session = Depends(get_db)):
    user_id = _user_id(user)
    release = db.query(ApiModelRelease).filter_by(id=release_id, status="published").first()
    if not release:
        raise HTTPException(404, "Không tìm thấy phiên bản đã phát hành.")
    draft = owned_draft(db, user_id, release.draft_id)
    config = DraftConfiguration.model_validate(draft.configuration)
    if draft.revision != release.revision or config.source_id != request.source_id:
        raise HTTPException(409, "Nguồn hoặc revision đã khác bản được kiểm thử.")
    source = db.query(ApiSource).filter_by(id=request.source_id, user_id=user_id).with_for_update().first()
    if not source:
        raise HTTPException(404, "Không tìm thấy nguồn API.")
    if (source.dataset_id, source.model_version) != (request.expected_dataset, request.expected_version):
        raise HTTPException(409, "Phiên bản nguồn đã thay đổi.")
    check = latest_check(db, draft.id, release.revision)
    if (not check or check.report["status"] != "passed" or check.checksum != release.checksum
            or source_fingerprint(source) != check.report.get("source_fingerprint")):
        raise HTTPException(409, "Kết quả kiểm thử chưa khớp phiên bản hoặc cấu hình nguồn.")
    if source.auth_type != "none" or urlsplit(source.url).query:
        raise HTTPException(422, "Luồng phát hành mới cần cơ chế tham chiếu credential cho nguồn có xác thực hoặc URL chứa query.")
    registry = _admin_registry()
    target = registry.get((release.dataset_id, release.model_version))
    if target is None or model_checksum(target) != release.checksum:
        raise HTTPException(409, "Runtime chưa thấy đúng bundle đã phát hành.")
    metadata = dict(source.metadata_info or {})
    if source.dataset_id is not None:
        current = registry.get((source.dataset_id, source.model_version))
        if (current is None or source.dataset_id != target.dataset_id
                or definition_contract(current.definition) != definition_contract(target.definition)
                or model_checksum(current) != bundle_checksum(current.definition, release.artifact["schema"])
                or (metadata.get("records_path") or "") != (config.records_path or "")
                or (metadata.get("pagination_mode") or "none") != config.pagination_mode
                or metadata.get("field_mapping") or metadata.get("legacy_checkpoint")):
            raise HTTPException(409, "Thay đổi cần đối soát schema hoặc checkpoint trước khi áp dụng.")
    _assert_api_source_idle(source.id)
    metadata.update(records_path=config.records_path or "", pagination_mode=config.pagination_mode,
                    model_bundle_checksum=release.checksum)
    source.dataset_id = target.dataset_id
    source.model_version = target.model_version
    source.metadata_info = metadata
    source.dashboard_slug = target.definition.get("dashboard_slug")
    db.commit()
    return {"source_id": source.id, "dataset_id": source.dataset_id, "model_version": source.model_version,
            "sync_started": False}


@router.post("/sources/{source_id}/schema-diff")
def schema_diff(source_id: int, request: SamplePayload, user=Depends(get_current_active_admin), db: Session = Depends(get_db)):
    user_id = _user_id(user)
    if request.source_id != source_id:
        raise HTTPException(422, "Nguồn lấy mẫu không khớp.")
    source = owned_source(db, user_id, source_id)
    model = _admin_registry().get((source.dataset_id, source.model_version))
    if model is None:
        raise HTTPException(422, "Nguồn cần gắn một phiên bản mô hình có trong registry.")
    claim_sample_slot(user_id)
    sample = sample_source(source.url, source_token(source), request.pagination_mode, request.records_path)
    mapping = (source.metadata_info or {}).get("field_mapping") or {}
    inverse = {target: alias for alias, target in mapping.items()}
    canonical = model.definition["source_to_canonical"]
    observations = {item["name"]: item["observed_type"] for item in sample["fields"]}
    result = []
    contract = set()
    for field in model.definition["fields"]:
        name = inverse.get(canonical[field["name"]], field["name"])
        contract.add(name)
        observed = observations.get(name)
        expected = JSON_TYPES.get(field["type"], field["type"])
        changed = observed is not None and observed not in {expected, "null-only"} and not (
            expected == "number" and observed == "integer")
        difference = ("unobserved" if not sample["row_count"] else "missing" if observed is None else
                      "uncertain" if observed == "null-only" else "type" if changed else "same")
        result.append({"field": name, "current": field["type"], "observed": observed, "difference": difference})
    result.extend({"field": name, "current": None, "observed": observed, "difference": "added"}
                  for name, observed in observations.items() if name not in contract)
    return {"dataset": model.dataset_id, "version": model.model_version, "sample": sample, "fields": result}


class EvolutionRequest(StrictPayload):
    expected_dataset: str = Field(max_length=255)
    expected_version: str = Field(max_length=255)
    proposed_version: str = Field(min_length=5, max_length=40, pattern=r"^(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)$")


@router.post("/sources/{source_id}/evolution-draft", status_code=201)
def evolution_draft(source_id: int, request: EvolutionRequest, user=Depends(get_current_active_admin), db: Session = Depends(get_db)):
    user_id = _user_id(user)
    source = owned_source(db, user_id, source_id)
    if (source.dataset_id, source.model_version) != (request.expected_dataset, request.expected_version):
        raise HTTPException(409, "Phiên bản nguồn đã thay đổi.")
    registry = _admin_registry()
    model = registry.get((source.dataset_id, source.model_version))
    if not model:
        raise HTTPException(404, "Không tìm thấy mô hình gốc.")
    if (source.dataset_id, request.proposed_version) in registry:
        raise HTTPException(409, "Phiên bản đề xuất đã có trong registry.")
    definition = model.definition
    metadata = source.metadata_info or {}
    layer = "gold" if definition.get("gold_table") else "silver"
    try:
        configuration = DraftConfiguration(
            source_id=source.id, records_path=metadata.get("records_path"),
            pagination_mode=metadata.get("pagination_mode") or "none", layer=layer,
            record_id_field=definition["record_id_field"], updated_at_field=definition["source_updated_at_field"],
            business_key=definition["business_key"][0] if len(definition["business_key"]) == 1 else "",
            gold_template_version=source.model_version if layer == "gold" else None,
            fields=[FieldMapping(
                source=field["name"], target=definition["source_to_canonical"][field["name"]],
                spark_type=field["type"], included=True, required=not field.get("nullable"),
                nullable=field.get("nullable", False),
            ) for field in definition["fields"]],
        )
    except ValueError:
        raise HTTPException(422, "Cấu hình gốc có trường hoặc kiểu chưa được builder hỗ trợ.")
    payload = DraftPayload(dataset_id=source.dataset_id, base_version=source.model_version,
                           proposed_version=request.proposed_version, configuration=configuration)
    draft = ApiModelDraft(user_id=user_id, **payload.model_dump())
    db.add(draft)
    db.commit()
    db.refresh(draft)
    return draft_data(draft)
