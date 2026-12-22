import ast
import json
import re
import uuid
from typing import Any, Literal
from urllib.parse import urlparse

import requests
from fastapi import APIRouter, Depends, HTTPException, Response, status
from pydantic import BaseModel
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from api.dependencies import get_current_active_admin, get_current_user
from core.security import decrypt_secret, encrypt_secret
from db.database import get_db
from db.models import ApiSource
from lakehouse.api_models import extract_records, get_model, load_models, model_checksum
from core.config import (
    AIRFLOW_API_DAG_ID,
    AIRFLOW_API_PASSWORD,
    AIRFLOW_API_USERNAME,
    AIRFLOW_WEBSERVER_URL,
    MOCK_API_INTERNAL_URL,
    MOCK_API_KEY,
    MOCK_API_PUBLIC_URL,
)


router = APIRouter()

DEMO_SCENARIOS = {
    "education.learning_outcomes": {
        "name": "Kết quả học tập",
        "path": "/api/v1/education/learning-outcomes",
        "description": "Dữ liệu kết quả học tập theo chương trình, năm học và học kỳ.",
        "dashboard_slug": "ctu-ioc-learning-outcomes",
    },
    "education.teaching_progress": {
        "name": "Tiến độ giảng dạy",
        "path": "/api/v1/education/teaching-progress",
        "description": "Dữ liệu tiến độ giảng dạy theo đơn vị và lớp học phần.",
        "dashboard_slug": "ctu-ioc-teaching-progress",
    },
}


class InspectApiSourceRequest(BaseModel):
    url: str
    source_id: int | None = None
    bearer_token: str | None = None
    limit: int = 3
    records_path: str = ""


class TriggerApiPipelineRequest(BaseModel):
    source_url: str
    bearer_token: str | None = None


class SaveApiSourceRequest(BaseModel):
    create_only: bool = False
    name: str
    dataset_id: str | None = None
    model_version: str | None = None
    records_path: str = ""
    field_mapping: dict[str, str] | None = None
    pagination_mode: Literal["none", "cursor", "page", "offset"] | None = None
    url: str
    description: str | None = None
    auth_type: str = "none"
    auth_config: dict[str, Any] | None = None
    bearer_token: str | None = None
    metadata_info: dict[str, Any] | None = None


class LoginAuthenticationRequest(BaseModel):
    login_url: str
    username: str
    password: str
    token_field: str = "access_token"
    username_field: str = "username"
    password_field: str = "password"
    request_format: Literal["json", "form"] = "json"


class ConfigureApiCredentialRequest(BaseModel):
    auth_type: Literal["none", "bearer", "login"]
    bearer_token: str | None = None
    login: LoginAuthenticationRequest | None = None
    auth_config: dict[str, Any] | None = None

def _airflow_auth():
    if not AIRFLOW_API_PASSWORD:
        raise HTTPException(
            status_code=503,
            detail="AIRFLOW_ADMIN_PASSWORD chưa được cấu hình cho backend.",
        )
    return (AIRFLOW_API_USERNAME, AIRFLOW_API_PASSWORD)


GX_API_TASKS = (
    ("gx_validate_silver", "Silver"),
    ("gx_validate_gold", "Gold"),
    ("gx_reconcile_silver_gold", "Reconciliation"),
)


def _parse_airflow_xcom(value):
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            try:
                value = ast.literal_eval(value)
            except (SyntaxError, ValueError):
                value = None
    return value if isinstance(value, dict) else None


def _bounded_gx_evidence(task_id: str, layer: str, value: dict[str, Any]):
    approval = value.get("approval") if isinstance(value.get("approval"), dict) else {}
    return {
        "task_id": task_id,
        "layer": layer,
        "status": value.get("status", "RESULT_UNAVAILABLE"),
        "dataset_id": value.get("dataset_id"),
        "data_asset_ref": value.get("data_asset_ref") or approval.get("data_asset_ref"),
        "source_kind": value.get("source_kind"),
        "validation_id": value.get("validation_id"),
        "validation_uri": value.get("validation_uri"),
        "merge_allowed": value.get("merge_allowed"),
        "coverage": value.get("coverage"),
        "contract_status": value.get("contract_status"),
        "nessie_branch": approval.get("validated_branch"),
        "snapshot_id": approval.get("validated_snapshot_id"),
        "nessie_commit_hash": approval.get("validated_commit_hash"),
    }


def _gx_evidence_for_run(airflow_base: str, tasks: list[dict[str, Any]]):
    task_states = {item.get("task_id"): item.get("state") for item in tasks}
    evidence = []
    task_names = (
        (("api_flow.gx_validate_silver", "Silver"), ("api_gold.gx_validate", "Gold"),
         ("api_gold.gx_reconcile", "Reconciliation"))
        if any(task_id and task_id.startswith("api_flow.") for task_id in task_states)
        else GX_API_TASKS
    )
    for task_id, layer in task_names:
        response = requests.get(
            f"{airflow_base}/taskInstances/{task_id}/xcomEntries/return_value",
            auth=_airflow_auth(),
            timeout=5,
        )
        value = (
            _parse_airflow_xcom(response.json().get("value"))
            if response.status_code == 200
            else None
        )
        if value:
            evidence.append(_bounded_gx_evidence(task_id, layer, value))
            continue
        state = task_states.get(task_id)
        status_value = {
            "failed": "FAILED",
            "upstream_failed": "BLOCKED",
            "running": "RUNNING",
            "queued": "PENDING",
            "success": "RESULT_UNAVAILABLE",
            "skipped": "SKIPPED",
        }.get(state, "PENDING" if state else "NOT_AVAILABLE")
        evidence.append({"task_id": task_id, "layer": layer, "status": status_value})
    return evidence


def _silver_publication_evidence(airflow_base: str, tasks: list[dict[str, Any]]):
    task_id = (
        "api_flow.publish_silver_candidate"
        if any(item.get("task_id") == "api_flow.publish_silver_candidate" for item in tasks)
        else "publish_silver_candidate"
    )
    response = requests.get(
        f"{airflow_base}/taskInstances/{task_id}/xcomEntries/return_value",
        auth=_airflow_auth(),
        timeout=5,
    )
    value = (
        _parse_airflow_xcom(response.json().get("value"))
        if response.status_code == 200
        else None
    )
    if value:
        return {
            "task_id": task_id,
            "status": value.get("status", "RESULT_UNAVAILABLE"),
            "dataset_id": value.get("dataset_id"),
            "candidate_branch": value.get("candidate_branch"),
            "candidate_hash": value.get("candidate_hash"),
            "publication_hash": value.get("publication_hash"),
            "validation_id": value.get("validation_id"),
        }
    state = next(
        (item.get("state") for item in tasks if item.get("task_id") == task_id),
        None,
    )
    status = {
        "failed": "FAILED",
        "upstream_failed": "BLOCKED",
        "running": "RUNNING",
        "queued": "PENDING",
        "success": "RESULT_UNAVAILABLE",
        "skipped": "SKIPPED",
    }.get(state, "PENDING" if state else "NOT_AVAILABLE")
    return {"task_id": task_id, "status": status}


def _mock_headers():
    return {"Authorization": f"Bearer {MOCK_API_KEY}"} if MOCK_API_KEY else {}


def _is_configured_mock_url(source_url: str) -> bool:
    source = urlparse(source_url)
    configured = urlparse(MOCK_API_PUBLIC_URL)
    return (
        source.scheme == configured.scheme
        and source.hostname == configured.hostname
        and source.port == configured.port
    )


def _airflow_source_url(source_url: str) -> str:
    parsed = urlparse(source_url)
    if parsed.hostname in {"localhost", "127.0.0.1"} and parsed.port == 8090:
        suffix = parsed.path or "/"
        if parsed.query:
            suffix = f"{suffix}?{parsed.query}"
        return f"{MOCK_API_INTERNAL_URL.rstrip('/')}{suffix}"
    return source_url


def _user_id(current_user):
    user_id = getattr(current_user, "id", None)
    if user_id is None:
        raise HTTPException(status_code=503, detail="Không xác định được người dùng trong cơ sở dữ liệu.")
    return user_id


def _persisted_metadata(request: SaveApiSourceRequest) -> dict[str, Any]:
    metadata = request.metadata_info or {}
    return {
        "dataset_id": request.dataset_id,
        "schema_version": metadata.get("schema_version"),
        "source_system": metadata.get("source_system"),
        "data_as_of": metadata.get("data_as_of"),
        "pagination": metadata.get("pagination") or {},
        **({"records_path": request.records_path} if request.records_path else {}),
        **({"field_mapping": request.field_mapping} if request.field_mapping else {}),
        **({"pagination_mode": request.pagination_mode} if request.pagination_mode else {}),
    }


def _safe_auth_config(config: dict[str, Any] | None) -> dict[str, Any]:
    config = config or {}
    return {
        key: config.get(key)
        for key in (
            "login_url", "username", "token_field", "username_field",
            "password_field", "request_format",
        )
        if config.get(key) not in (None, "")
    }


def _extract_token(payload: Any, field_path: str) -> str | None:
    value = payload
    for part in field_path.split("."):
        if not isinstance(value, dict):
            return None
        value = value.get(part)
    return value.strip() if isinstance(value, str) and value.strip() else None


def _login_for_token(request: LoginAuthenticationRequest) -> str:
    parsed = urlparse(request.login_url.strip())
    if parsed.scheme not in {"http", "https"} or not parsed.netloc or parsed.username or parsed.password:
        raise HTTPException(status_code=422, detail="URL đăng nhập không hợp lệ.")
    if not request.username.strip() or not request.password:
        raise HTTPException(status_code=422, detail="Tên đăng nhập và mật khẩu là bắt buộc.")

    credentials = {
        request.username_field: request.username.strip(),
        request.password_field: request.password,
    }
    try:
        if request.request_format == "form":
            response = requests.post(request.login_url.strip(), data=credentials, timeout=20)
        else:
            response = requests.post(request.login_url.strip(), json=credentials, timeout=20)
    except requests.RequestException as exc:
        raise HTTPException(status_code=503, detail=f"Không thể kết nối API đăng nhập: {exc}") from exc

    if response.status_code not in (200, 201):
        # HTTP 401 is reserved for an invalid Lakehouse session. An upstream
        # login failure is a source-credential validation error; returning 401
        # here would make the frontend's global interceptor log the user out.
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"API đăng nhập từ chối xác thực (HTTP {response.status_code}).",
        )
    try:
        payload = response.json()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="API đăng nhập không trả về JSON hợp lệ.") from exc
    token = _extract_token(payload, request.token_field)
    if not token:
        raise HTTPException(status_code=422, detail=f"Không tìm thấy token tại trường '{request.token_field}'.")
    return token


def _stored_bearer_token(source: ApiSource) -> str:
    if not source.credential_ciphertext:
        return ""
    try:
        return decrypt_secret(source.credential_ciphertext)
    except ValueError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/api-sources")
def list_api_sources(
    current_user=Depends(get_current_user),
    db: Session = Depends(get_db),
):
    return [
        source.to_dict()
        for source in db.query(ApiSource)
        .filter(ApiSource.user_id == _user_id(current_user))
        .order_by(ApiSource.created_at.desc())
        .all()
    ]


@router.get("/api-sources/models")
def list_api_models(current_user=Depends(get_current_user)):
    return [
        {"dataset_id": dataset, "model_version": version}
        for dataset, version in load_models()
    ]



def _admin_registry():
    try:
        return load_models()
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=503, detail="Không thể đọc registry mô hình API.") from exc


def _admin_model_metadata(model):
    config = model.definition
    return {
        "model_version": model.model_version,
        "schema_version": config["schema_version"],
        "layer": (
            "gold" if config.get("gold_table") and config.get("dbt_selector")
            else "silver" if config.get("silver_processor")
            else "bronze"
        ),
    }


def _admin_model_sources(db, user, dataset_id=None):
    columns = (ApiSource.id, ApiSource.name, ApiSource.dataset_id, ApiSource.model_version)
    query = db.query(*columns).filter(
        ApiSource.user_id == _user_id(user), ApiSource.dataset_id.is_not(None),
    )
    if dataset_id is not None:
        query = query.filter(ApiSource.dataset_id == dataset_id)
    return [
        {"id": source.id, "name": source.name, "dataset_id": source.dataset_id,
         "model_version": source.model_version}
        for source in query.order_by(ApiSource.name, ApiSource.id).all()
    ]


@router.get("/admin/api-models")
def list_admin_api_models(
    current_user=Depends(get_current_active_admin), db: Session = Depends(get_db),
):
    datasets = {}
    for (dataset_id, _), model in _admin_registry().items():
        dataset = datasets.setdefault(dataset_id, {
            "dataset_id": dataset_id, "versions": [], "sources": [],
        })
        dataset["versions"].append(_admin_model_metadata(model))
    for source in _admin_model_sources(db, current_user):
        if source["dataset_id"] in datasets:
            datasets[source["dataset_id"]]["sources"].append(source)
    return list(datasets.values())


@router.get("/admin/api-models/{dataset_id}/versions/{version}")
def get_admin_api_model(
    dataset_id: str, version: str,
    current_user=Depends(get_current_active_admin), db: Session = Depends(get_db),
):
    model = _admin_registry().get((dataset_id, version))
    if model is None:
        raise HTTPException(status_code=404, detail="Không tìm thấy phiên bản mô hình API.")
    try:
        schema = json.loads(
            (model.path.parent / model.definition["json_schema_path"]).read_text(encoding="utf-8")
        )
        yaml_text = model.path.read_text(encoding="utf-8")
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=503, detail="Không thể đọc cấu hình mô hình API.") from exc
    return {
        "dataset_id": dataset_id,
        **_admin_model_metadata(model),
        "sources": _admin_model_sources(db, current_user, dataset_id),
        "yaml": yaml_text,
        "json_schema": schema,
    }

@router.post("/api-sources", status_code=status.HTTP_201_CREATED)
def save_api_source(
    request: SaveApiSourceRequest,
    response: Response,
    current_user=Depends(get_current_user),
    db: Session = Depends(get_db),
):
    model = None
    if request.model_version and not request.dataset_id:
        raise HTTPException(status_code=422, detail="Cần chọn dataset cho phiên bản model.")
    if request.dataset_id:
        try:
            model = get_model(request.dataset_id, request.model_version)
            targets = list((request.field_mapping or {}).values())
            canonical_fields = model.definition["source_to_canonical"].values()
            if len(set(targets)) != len(targets) or any(target not in canonical_fields for target in targets):
                raise ValueError("Ánh xạ phải trỏ tới các trường chuẩn khác nhau của model.")
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    parsed = urlparse(request.url.strip())
    if parsed.scheme not in {"http", "https"} or not parsed.netloc or parsed.username or parsed.password:
        raise HTTPException(status_code=422, detail="URL API không hợp lệ.")
    if not request.name.strip():
        raise HTTPException(status_code=422, detail="Tên nguồn dữ liệu không được để trống.")
    if request.auth_type not in {"none", "bearer", "login"}:
        raise HTTPException(status_code=422, detail="Kiểu xác thực không được hỗ trợ.")

    user_id = _user_id(current_user)
    source_url = request.url.strip()
    source = (
        db.query(ApiSource)
        .filter(ApiSource.user_id == user_id, ApiSource.url == source_url)
        .first()
    )
    is_new = source is None
    if request.create_only and not is_new:
        raise HTTPException(409, "URL đã tồn tại. Hãy chọn nguồn API đã lưu.")
    if model and model.definition.get("portal_release"):
        raise HTTPException(422, "Dùng thao tác Áp dụng phiên bản đối với model phát hành từ wizard.")
    if source and (source.metadata_info or {}).get("model_bundle_checksum"):
        raise HTTPException(409, "Nguồn đang dùng bản phát hành của wizard. Dùng thao tác Áp dụng phiên bản.")
    if is_new:
        source = ApiSource(user_id=user_id, url=source_url)
        db.add(source)

    source.name = request.name.strip()
    keep_checkpoint = source.dataset_id == request.dataset_id and (source.metadata_info or {}).get("legacy_checkpoint")
    source.dataset_id = request.dataset_id
    source.model_version = model.model_version if model else None
    source.description = (request.description or "").strip() or None
    source.auth_type = request.auth_type
    if request.auth_config is not None or is_new:
        source.auth_config = _safe_auth_config(request.auth_config)
    source.metadata_info = _persisted_metadata(request)
    if keep_checkpoint:
        source.metadata_info["legacy_checkpoint"] = True
    source.dashboard_slug = model.definition.get("dashboard_slug") if model else None
    source.status = "READY"

    bearer_token = (request.bearer_token or "").strip()
    if not bearer_token and _is_configured_mock_url(source_url) and MOCK_API_KEY:
        bearer_token = MOCK_API_KEY
    if request.auth_type == "none":
        source.credential_ciphertext = None
    elif bearer_token:
        source.credential_ciphertext = encrypt_secret(bearer_token)
    elif is_new:
        raise HTTPException(status_code=422, detail="Credential là bắt buộc cho phương thức xác thực đã chọn.")

    try:
        db.commit()
        db.refresh(source)
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(status_code=409, detail="Metadata nguồn API xung đột với dữ liệu hiện có.") from exc
    except SQLAlchemyError as exc:
        db.rollback()
        raise HTTPException(status_code=503, detail="Không thể lưu metadata nguồn API vào PostgreSQL.") from exc

    if not is_new:
        response.status_code = status.HTTP_200_OK
    return source.to_dict()


@router.post("/api-sources/authenticate")
def authenticate_api_source(
    request: LoginAuthenticationRequest,
    current_user=Depends(get_current_user),
):
    return {"access_token": _login_for_token(request)}


@router.put("/api-sources/{source_id}/credentials")
def configure_api_source_credentials(
    source_id: int,
    request: ConfigureApiCredentialRequest,
    current_user=Depends(get_current_user),
    db: Session = Depends(get_db),
):
    source = (
        db.query(ApiSource)
        .filter(ApiSource.id == source_id, ApiSource.user_id == _user_id(current_user))
        .first()
    )
    if not source:
        raise HTTPException(status_code=404, detail="Không tìm thấy profile nguồn API.")

    token = (request.bearer_token or "").strip()
    auth_config = request.auth_config
    if request.auth_type == "login":
        if not request.login:
            raise HTTPException(status_code=422, detail="Thiếu cấu hình đăng nhập API.")
        token = _login_for_token(request.login)
        auth_config = request.login.model_dump(exclude={"password"})
    elif request.auth_type == "bearer" and not token:
        raise HTTPException(status_code=422, detail="Bearer Token là bắt buộc.")

    source.auth_type = request.auth_type
    source.auth_config = _safe_auth_config(auth_config)
    source.credential_ciphertext = encrypt_secret(token) if token else None
    try:
        db.commit()
        db.refresh(source)
    except SQLAlchemyError as exc:
        db.rollback()
        raise HTTPException(status_code=503, detail="Không thể cập nhật xác thực cho profile API.") from exc
    return source.to_dict()


@router.delete("/api-sources/{source_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_api_source(
    source_id: int,
    current_user=Depends(get_current_user),
    db: Session = Depends(get_db),
):
    source = (
        db.query(ApiSource)
        .filter(ApiSource.id == source_id, ApiSource.user_id == _user_id(current_user))
        .first()
    )
    if not source:
        raise HTTPException(status_code=404, detail="Không tìm thấy profile nguồn API.")
    try:
        db.delete(source)
        db.commit()
    except SQLAlchemyError as exc:
        db.rollback()
        raise HTTPException(status_code=503, detail="Không thể xóa profile nguồn API.") from exc


@router.post("/api-sources/inspect")
def inspect_api_source(
    request: InspectApiSourceRequest,
    current_user=Depends(get_current_user),
    db: Session = Depends(get_db),
):
    parsed = urlparse(request.url.strip())
    if parsed.scheme not in {"http", "https"} or not parsed.netloc or parsed.username or parsed.password:
        raise HTTPException(status_code=422, detail="URL API không hợp lệ.")

    headers = {}
    if request.bearer_token:
        headers["Authorization"] = f"Bearer {request.bearer_token}"
    elif request.source_id:
        source = (
            db.query(ApiSource)
            .filter(ApiSource.id == request.source_id, ApiSource.user_id == _user_id(current_user))
            .first()
        )
        if not source:
            raise HTTPException(status_code=404, detail="Không tìm thấy profile nguồn API.")
        stored_token = _stored_bearer_token(source)
        if source.auth_type in {"bearer", "login"} and not stored_token:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Profile cần được xác thực lại.",
            )
        if stored_token:
            headers["Authorization"] = f"Bearer {stored_token}"
    if not headers and _is_configured_mock_url(request.url) and MOCK_API_KEY:
        # The local demo secret stays server-side. Portal users should not
        # need to know infrastructure credentials just to run the demo.
        headers.update(_mock_headers())

    try:
        response = requests.get(
            request.url,
            params={"limit": max(1, min(request.limit, 20))} if _is_configured_mock_url(request.url) else None,
            headers=headers,
            timeout=20,
        )
    except requests.RequestException as exc:
        raise HTTPException(status_code=503, detail=f"Không thể kết nối API nguồn: {exc}") from exc

    if response.status_code != 200:
        if response.status_code == 401:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="API nguồn từ chối xác thực. Hãy kiểm tra Bearer Token hoặc cấu hình MOCK_API_KEY.",
            )
        raise HTTPException(
            status_code=502,
            detail=f"API nguồn trả về HTTP {response.status_code}.",
        )

    try:
        payload = response.json()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="API nguồn không trả về JSON hợp lệ.") from exc

    try:
        records = extract_records(payload, request.records_path)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    payload = payload if isinstance(payload, dict) else {}
    dataset_id = payload.get("dataset")

    return {
        "dataset_id": dataset_id,
        "schema_version": payload.get("schema_version"),
        "source_system": payload.get("source_system"),
        "data_as_of": payload.get("data_as_of"),
        "pagination": payload.get("pagination", {}),
        "data": records[: max(1, min(request.limit, 20))],
    }


@router.get("/api-sources/demo-scenarios")
def list_demo_scenarios(current_user=Depends(get_current_user)):
    return [
        {
            "id": dataset_id,
            "dataset_id": dataset_id,
            "name": scenario["name"],
            "description": scenario["description"],
            "url": f"{MOCK_API_PUBLIC_URL.rstrip('/')}{scenario['path']}",
            "status": "Sẵn sàng demo",
            "dashboard_slug": scenario["dashboard_slug"],
        }
        for dataset_id, scenario in DEMO_SCENARIOS.items()
    ]


@router.get("/api-sources/demo-scenarios/{dataset_id}/preview")
def preview_demo_scenario(
    dataset_id: str,
    limit: int = 3,
    current_user=Depends(get_current_user),
):
    scenario = DEMO_SCENARIOS.get(dataset_id)
    if not scenario:
        raise HTTPException(status_code=404, detail="Không tìm thấy kịch bản demo.")

    safe_limit = max(1, min(limit, 20))
    url = f"{MOCK_API_PUBLIC_URL.rstrip('/')}{scenario['path']}"
    try:
        response = requests.get(
            url,
            params={"limit": safe_limit},
            headers=_mock_headers(),
            timeout=15,
        )
    except requests.RequestException as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Không thể kết nối CTU IOC Mock API: {exc}",
        ) from exc

    if response.status_code != 200:
        raise HTTPException(
            status_code=502,
            detail=f"Mock API trả về lỗi {response.status_code}: {response.text}",
        )

    payload = response.json()
    return {
        "dataset_id": payload.get("dataset", dataset_id),
        "schema_version": payload.get("schema_version"),
        "source_system": payload.get("source_system"),
        "data_as_of": payload.get("data_as_of"),
        "pagination": payload.get("pagination", {}),
        "data": payload.get("data", []),
    }


@router.post("/api-sources/{dataset_id}/runs", status_code=201)
def trigger_api_dataset_pipeline(
    dataset_id: str,
    request: TriggerApiPipelineRequest,
    current_user=Depends(get_current_user),
    db: Session = Depends(get_db),
):
    parsed = urlparse(request.source_url.strip())
    if parsed.scheme not in {"http", "https"} or not parsed.netloc or parsed.username or parsed.password:
        raise HTTPException(status_code=422, detail="URL API nguồn không hợp lệ.")

    source = (
        db.query(ApiSource)
        .filter(
            ApiSource.user_id == _user_id(current_user),
            ApiSource.dataset_id == dataset_id,
            ApiSource.url == request.source_url.strip(),
        )
        .with_for_update()
        .first()
    )
    if not source:
        raise HTTPException(status_code=404, detail="Nguồn API chưa được lưu hoặc không thuộc người dùng hiện tại.")

    return _start_api_run(source, request.bearer_token)


def _assert_api_source_idle(source_id):
    url = f"{AIRFLOW_WEBSERVER_URL}/api/v1/dags/{AIRFLOW_API_DAG_ID}/dagRuns"
    try:
        for offset in range(0, 1000, 100):
            response = requests.get(url, params={"state": ["queued", "running"], "limit": 100, "offset": offset},
                                    auth=_airflow_auth(), timeout=5)
            response.raise_for_status()
            payload = response.json()
            runs = payload["dag_runs"]
            if any(str((run.get("conf") or {}).get("source_id")) == str(source_id) for run in runs):
                raise HTTPException(409, "Nguồn đang có run chờ hoặc đang chạy.")
            if offset + len(runs) >= payload["total_entries"]:
                return
            if not runs:
                break
    except (requests.RequestException, ValueError, TypeError, KeyError):
        pass
    raise HTTPException(503, "Không xác nhận được trạng thái run hiện tại của nguồn.")


def _start_api_run(source: ApiSource, token: str | None = None):
    dataset_id = source.dataset_id
    version = getattr(source, "model_version", None)
    source_options = source.metadata_info or {}
    checksum = source_options.get("model_bundle_checksum")
    if dataset_id:
        try:
            model = get_model(dataset_id, version)
            version = model.model_version
            if model.definition.get("portal_release") and (
                not checksum or model_checksum(model) != checksum or source.auth_type != "none"
                or urlparse(source.url).query or token
            ):
                raise HTTPException(409, "Nguồn chưa sẵn sàng để Sync với bundle đã phát hành.")
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
    options = {
        key: source_options[key]
        for key in ("records_path", "field_mapping", "pagination_mode")
        if source_options.get(key)
    }
    if dataset_id and not source_options.get("legacy_checkpoint"):
        options.setdefault("pagination_mode", "none")

    bearer_token = "" if checksum else (token or "").strip() or _stored_bearer_token(source)
    if source.auth_type in {"bearer", "login"} and not bearer_token:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Profile nguồn API cần được xác thực lại.",
        )

    dag_run_id = f"portal_api__{source.id}__{uuid.uuid4().hex[:12]}"
    airflow_url = (
        f"{AIRFLOW_WEBSERVER_URL}/api/v1/dags/"
        f"{AIRFLOW_API_DAG_ID}/dagRuns"
    )
    try:
        response = requests.post(
            airflow_url,
            json={
                "dag_run_id": dag_run_id,
                "conf": {
                    "dataset_id": dataset_id,
                    "model_version": version,
                    "model_checksum": checksum,
                    "source_id": source.id,
                    "source_kind": "api",
                    "source_checkpoint_id": None if source_options.get("legacy_checkpoint") else source.id,
                    "source_options": options,
                    "source_api_url": _airflow_source_url(source.url),
                    "source_api_key": bearer_token or "",
                },
            },
            auth=_airflow_auth(),
            timeout=30,
        )
    except requests.RequestException as exc:
        raise HTTPException(
            status_code=503,
            detail="Không thể kết nối Airflow.",
        ) from exc

    if response.status_code not in (200, 201):
        raise HTTPException(
            status_code=502,
            detail="Airflow không thể khởi chạy pipeline.",
        )

    payload = response.json()
    return {
        "dag_id": AIRFLOW_API_DAG_ID,
        "dag_run_id": payload.get("dag_run_id", dag_run_id),
        "dataset_id": dataset_id,
        "model_version": version,
        "state": payload.get("state", "queued"),
        "dashboard_slug": source.dashboard_slug,
    }


@router.post("/api-sources/{source_id}/sync", status_code=status.HTTP_201_CREATED)
def sync_api_source_profile(
    source_id: int,
    current_user=Depends(get_current_user),
    db: Session = Depends(get_db),
):
    source = (
        db.query(ApiSource)
        .filter(ApiSource.id == source_id, ApiSource.user_id == _user_id(current_user))
        .with_for_update()
        .first()
    )
    if not source:
        raise HTTPException(status_code=404, detail="Không tìm thấy profile nguồn API.")
    return _start_api_run(source)


@router.get("/api-sources/runs/{dag_run_id}")
def get_api_dataset_pipeline_status(
    dag_run_id: str,
    current_user=Depends(get_current_user),
    db: Session = Depends(get_db),
):
    prefix, separator, run_token = dag_run_id.rpartition("__")
    source_prefix, source_separator, source_id = prefix.rpartition("__")
    if (not separator or not source_separator or source_prefix != "portal_api"
            or not re.fullmatch(r"[0-9]{1,10}", source_id) or not re.fullmatch(r"[0-9a-f]{12}", run_token)):
        raise HTTPException(404, "Không tìm thấy lần chạy pipeline.")
    source = db.query(ApiSource.id).filter(ApiSource.id == int(source_id), ApiSource.user_id == _user_id(current_user)).first()
    if source is None:
        raise HTTPException(404, "Không tìm thấy lần chạy pipeline.")
    airflow_base = (
        f"{AIRFLOW_WEBSERVER_URL}/api/v1/dags/"
        f"{AIRFLOW_API_DAG_ID}/dagRuns/{dag_run_id}"
    )
    try:
        run_response = requests.get(
            airflow_base,
            auth=_airflow_auth(),
            timeout=10,
        )
        if run_response.status_code == 404:
            raise HTTPException(status_code=404, detail="Không tìm thấy lần chạy pipeline.")
        if run_response.status_code != 200:
            raise HTTPException(
                status_code=502,
                detail="Không đọc được trạng thái Airflow.",
            )

        tasks_response = requests.get(
            f"{airflow_base}/taskInstances",
            auth=_airflow_auth(),
            timeout=10,
        )
        tasks = []
        if tasks_response.status_code == 200:
            tasks = [
                {
                    "task_id": item.get("task_id"),
                    "state": item.get("state"),
                    "start_date": item.get("start_date"),
                    "end_date": item.get("end_date"),
                }
                for item in tasks_response.json().get("task_instances", [])
            ]

        run = run_response.json()
        conf = run.get("conf") or {}
        unregistered = conf.get("source_id") and not conf.get("dataset_id")
        try:
            gx_validations = [] if unregistered else _gx_evidence_for_run(airflow_base, tasks)
        except requests.RequestException:
            gx_validations = [
                {"task_id": task_id, "layer": layer, "status": "RESULT_UNAVAILABLE"}
                for task_id, layer in GX_API_TASKS
            ]
        try:
            silver_publication = None if unregistered else _silver_publication_evidence(airflow_base, tasks)
        except requests.RequestException:
            silver_publication = {
                "task_id": "publish_silver_candidate",
                "status": "RESULT_UNAVAILABLE",
            }
        return {
            "dag_id": AIRFLOW_API_DAG_ID,
            "dag_run_id": dag_run_id,
            "state": run.get("state", "unknown"),
            "start_date": run.get("start_date"),
            "end_date": run.get("end_date"),
            "tasks": tasks,
            "gx_validations": gx_validations,
            "silver_publication": silver_publication,
        }
    except HTTPException:
        raise
    except requests.RequestException as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Không thể kết nối Airflow: {exc}",
        ) from exc
