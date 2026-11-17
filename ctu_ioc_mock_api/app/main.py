from __future__ import annotations

import base64
import binascii
import copy
import hashlib
import hmac
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock
from typing import List, Optional, Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Response, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, ConfigDict, Field, field_validator


APP_DIR = Path(__file__).resolve().parent
DATA_FILE = APP_DIR / "data" / "learning_outcomes.json"
TEACHING_DATA_FILE = APP_DIR / "data" / "teaching_progress.json"

SOURCE_SYSTEM = "ctu_ioc"

# Backward-compatible Learning Outcomes constants used by existing tests/tools.
DATASET = "education.learning_outcomes"
SCHEMA_VERSION = "2.0"

TEACHING_DATASET = "education.teaching_progress"
TEACHING_SCHEMA_VERSION = "1.0-demo"

MAX_LIMIT = 500

app = FastAPI(
    title="CTU IOC Mock API",
    version="1.2.0",
    description=(
        "Mock REST API for Data Lakehouse platform testing. "
        "Learning Outcomes keeps its established mock contract. "
        "Teaching Progress is an explicit DEMO / ASSUMED contract and is NOT "
        "a verified CTU IOC production contract. Endpoints under /mock/* are "
        "test-only."
    ),
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


class LearningOutcomeRecord(BaseModel):
    model_config = ConfigDict(extra="allow")

    record_id: str
    program_code: str
    program_name: str
    academic_year: str = Field(pattern=r"^\d{4}-\d{4}$")
    semester: int = Field(ge=1)

    student_count: int = Field(ge=0)

    passed_course_count: int = Field(ge=0)
    attempted_course_count: int = Field(ge=0)

    gpa_point_sum: float = Field(ge=0)
    gpa_student_count: int = Field(ge=0)

    warning_student_count: int = Field(ge=0)
    dropout_risk_student_count: int = Field(ge=0)

    on_track_student_count: int = Field(ge=0)
    progress_evaluated_student_count: int = Field(ge=0)

    updated_at: datetime
    is_deleted: bool


class TeachingProgressRecord(BaseModel):
    """DEMO / ASSUMED Teaching Progress source record."""

    model_config = ConfigDict(extra="allow")

    record_id: str
    unit_code: str
    unit_name: str
    course_section_code: str
    academic_year: str
    semester: int
    progress_percent: float
    updated_at: datetime


class KpiCuscRecord(BaseModel):
    """Synthetic KPI contract; not a verified production API."""
    model_config = ConfigDict(extra="forbid")
    record_id: str = Field(min_length=1)
    ma_chi_tieu: str = Field(min_length=1)
    nhom_don_vi: str = Field(min_length=1)
    quy_danh_gia: str = Field(pattern=r"^Q[1-4]/[0-9]{4}$")
    noi_dung_muc_tieu: str = Field(min_length=1)
    dinh_ky_thu_thap: str = Field(min_length=1)
    muc_dang_ky: Optional[str]
    muc_dat: Optional[str]
    ket_qua_he_thong: Literal['CHƯA ĐẾN KỲ ĐÁNH GIÁ', 'KHÔNG ĐẠT', 'ĐẠT']
    nguyen_nhan: Optional[str]
    hanh_dong_khac_phuc: Optional[str]
    file_nguon: str = Field(min_length=1)
    minh_chung_type: str = Field(min_length=1)
    minh_chung_path: str = Field(min_length=1)
    muc_dang_ky_numeric: Optional[float] = Field(allow_inf_nan=False)
    muc_dat_numeric: Optional[float] = Field(allow_inf_nan=False)
    updated_at: datetime
    is_deleted: Literal[False]

    @field_validator("updated_at")
    @classmethod
    def timezone_required(cls, value):
        if value.tzinfo is None:
            raise ValueError("updated_at must include timezone")
        return value


class Pagination(BaseModel):
    returned_records: int
    has_more: bool
    next_cursor: Optional[str] = None


class LearningOutcomesResponse(BaseModel):
    source_system: str
    dataset: str
    schema_version: str
    generated_at: datetime
    data_as_of: datetime
    data: List[LearningOutcomeRecord]
    pagination: Pagination


class TeachingProgressResponse(BaseModel):
    source_system: str
    dataset: str
    schema_version: str
    generated_at: datetime
    data_as_of: datetime
    data: List[TeachingProgressRecord]
    pagination: Pagination


class KpiCuscResponse(BaseModel):
    source_system: str
    dataset: str
    schema_version: str
    generated_at: datetime
    data_as_of: datetime
    data: List[KpiCuscRecord]
    pagination: Pagination


class HealthResponse(BaseModel):
    status: str
    service: str
    dataset: str
    schema_version: str
    records_loaded: int
    active_scenario: str


class ScenarioResponse(BaseModel):
    active_scenario: str
    records_loaded: int
    note: str


class LoginRequest(BaseModel):
    username: str
    password: str


class LoginResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int


def _load_json_records(
    path: Path,
    model: type[BaseModel],
) -> list[dict]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    records = payload["data"]

    validated = [
        model.model_validate(item)
        for item in records
    ]
    return [
        item.model_dump(mode="json")
        for item in validated
    ]


def _load_baseline() -> list[dict]:
    return _load_json_records(
        DATA_FILE,
        LearningOutcomeRecord,
    )


def _load_teaching_baseline() -> list[dict]:
    return _load_json_records(
        TEACHING_DATA_FILE,
        TeachingProgressRecord,
    )


BASELINE_RECORDS = _load_baseline()
TEACHING_BASELINE_RECORDS = _load_teaching_baseline()
KPI_BASELINE_RECORDS = _load_json_records(APP_DIR / "data/kpi_cusc.json", KpiCuscRecord)

STATE_LOCK = Lock()
STATE = {
    "scenario": "baseline",
    "records": copy.deepcopy(BASELINE_RECORDS),
}


def _auth_required() -> bool:
    return os.getenv("MOCK_AUTH_REQUIRED", "false").strip().lower() in {
        "1", "true", "yes", "on",
    }


def _token_ttl_seconds() -> int:
    try:
        return max(60, int(os.getenv("MOCK_API_TOKEN_TTL_SECONDS", "3600")))
    except ValueError:
        return 3600


def _b64url_encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")


def _b64url_decode(value: str) -> bytes:
    return base64.urlsafe_b64decode((value + "=" * (-len(value) % 4)).encode("ascii"))


def _issue_access_token(username: str) -> str:
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "sub": username,
        "iss": "ctu-ioc-mock-api",
        "iat": now,
        "exp": now + _token_ttl_seconds(),
    }
    encoded_header = _b64url_encode(
        json.dumps(header, separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    encoded_payload = _b64url_encode(
        json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    signing_input = f"{encoded_header}.{encoded_payload}".encode("ascii")
    secret = os.getenv(
        "MOCK_API_TOKEN_SECRET",
        "ctu-ioc-local-test-token-secret-change-me",
    ).encode("utf-8")
    signature = hmac.new(secret, signing_input, hashlib.sha256).digest()
    return f"{encoded_header}.{encoded_payload}.{_b64url_encode(signature)}"


def _valid_access_token(token: str) -> bool:
    try:
        encoded_header, encoded_payload, encoded_signature = token.split(".")
        signing_input = f"{encoded_header}.{encoded_payload}".encode("ascii")
        secret = os.getenv(
            "MOCK_API_TOKEN_SECRET",
            "ctu-ioc-local-test-token-secret-change-me",
        ).encode("utf-8")
        expected_signature = hmac.new(secret, signing_input, hashlib.sha256).digest()
        supplied_signature = _b64url_decode(encoded_signature)
        if not hmac.compare_digest(expected_signature, supplied_signature):
            return False

        header = json.loads(_b64url_decode(encoded_header))
        payload = json.loads(_b64url_decode(encoded_payload))
        return (
            header.get("alg") == "HS256"
            and payload.get("iss") == "ctu-ioc-mock-api"
            and payload.get("sub") == os.getenv("MOCK_API_USERNAME", "lakehouse_test")
            and int(payload.get("exp", 0)) > int(time.time())
        )
    except (
        ValueError,
        TypeError,
        UnicodeDecodeError,
        json.JSONDecodeError,
        binascii.Error,
    ):
        return False


def require_api_key(
    authorization: Optional[str] = Header(default=None),
) -> None:
    """
    Accept a token issued by the login endpoint. A configured static
    MOCK_API_KEY remains valid for backward compatibility.
    """
    static_key = os.getenv("MOCK_API_KEY", "")
    if not _auth_required() and not static_key:
        return

    scheme, separator, token = (authorization or "").partition(" ")
    static_key_matches = bool(static_key) and hmac.compare_digest(token, static_key)
    if (
        not separator
        or scheme.lower() != "bearer"
        or not token
        or (not static_key_matches and not _valid_access_token(token))
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing or invalid bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )


def _parse_iso8601(value: Optional[str]) -> Optional[datetime]:
    if value is None:
        return None

    try:
        normalized = (
            value[:-1] + "+00:00"
            if value.endswith("Z")
            else value
        )
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail="updated_after must be a valid ISO-8601 timestamp",
        ) from exc

    if parsed.tzinfo is None:
        raise HTTPException(
            status_code=400,
            detail="updated_after must include a timezone",
        )

    return parsed


def _encode_cursor(offset: int) -> str:
    raw = f"offset:{offset}".encode("utf-8")
    return (
        base64.urlsafe_b64encode(raw)
        .decode("ascii")
        .rstrip("=")
    )


def _decode_cursor(cursor: Optional[str]) -> int:
    if not cursor:
        return 0

    try:
        padding = "=" * (-len(cursor) % 4)
        decoded = base64.urlsafe_b64decode(
            (cursor + padding).encode("ascii")
        ).decode("utf-8")
        prefix, value = decoded.split(":", 1)
        if prefix != "offset":
            raise ValueError
        offset = int(value)
        if offset < 0:
            raise ValueError
        return offset
    except (ValueError, UnicodeDecodeError) as exc:
        raise HTTPException(
            status_code=400,
            detail="Invalid cursor",
        ) from exc


def _to_aware_datetime(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        dt = value
    else:
        normalized = (
            value[:-1] + "+00:00"
            if value.endswith("Z")
            else value
        )
        dt = datetime.fromisoformat(normalized)

    if dt.tzinfo is None:
        raise ValueError("updated_at must be timezone-aware")

    return dt


def _sorted_records(records: list[dict]) -> list[dict]:
    return sorted(
        records,
        key=lambda r: (
            _to_aware_datetime(r["updated_at"]),
            r["record_id"],
        ),
    )


def _data_as_of(records: list[dict]) -> datetime:
    if not records:
        return datetime.now(timezone.utc)

    return max(
        _to_aware_datetime(r["updated_at"])
        for r in records
    )


def _page_records(
    records: list[dict],
    *,
    updated_after: Optional[str],
    cursor: Optional[str],
    limit: int,
) -> tuple[list[dict], bool, Optional[str]]:
    watermark = _parse_iso8601(updated_after)
    offset = _decode_cursor(cursor)

    ordered = _sorted_records(
        copy.deepcopy(records)
    )

    if watermark is not None:
        ordered = [
            record
            for record in ordered
            if _to_aware_datetime(record["updated_at"])
            > watermark
        ]

    page = ordered[offset: offset + limit]
    next_offset = offset + len(page)
    has_more = next_offset < len(ordered)

    return (
        page,
        has_more,
        _encode_cursor(next_offset)
        if has_more
        else None,
    )


@app.get("/health", response_model=HealthResponse)
def health() -> HealthResponse:
    with STATE_LOCK:
        return HealthResponse(
            status="ok",
            service="ctu-ioc-mock-api",
            dataset=DATASET,
            schema_version=SCHEMA_VERSION,
            records_loaded=len(STATE["records"]),
            active_scenario=STATE["scenario"],
        )


@app.post("/auth/login", response_model=LoginResponse, include_in_schema=False)
@app.post("/api/v1/auth/login", response_model=LoginResponse)
def login(request: LoginRequest) -> LoginResponse:
    expected_username = os.getenv("MOCK_API_USERNAME", "lakehouse_test")
    expected_password = os.getenv("MOCK_API_PASSWORD", "Lakehouse@123")
    username_matches = hmac.compare_digest(request.username, expected_username)
    password_matches = hmac.compare_digest(request.password, expected_password)
    if not username_matches or not password_matches:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid username or password",
        )

    return LoginResponse(
        access_token=_issue_access_token(expected_username),
        expires_in=_token_ttl_seconds(),
    )


@app.get(
    "/api/v1/education/learning-outcomes",
    response_model=LearningOutcomesResponse,
    dependencies=[Depends(require_api_key)],
)
def get_learning_outcomes(
    response: Response,
    updated_after: Optional[str] = Query(
        default=None,
        description=(
            "Return records whose updated_at is strictly newer "
            "than this ISO-8601 timestamp."
        ),
    ),
    cursor: Optional[str] = Query(
        default=None,
        description=(
            "Opaque cursor returned by the previous response."
        ),
    ),
    limit: int = Query(
        default=100,
        ge=1,
        le=MAX_LIMIT,
    ),
) -> LearningOutcomesResponse:
    with STATE_LOCK:
        all_records = copy.deepcopy(
            STATE["records"]
        )
        active_scenario = STATE["scenario"]

    page, has_more, next_cursor = _page_records(
        all_records,
        updated_after=updated_after,
        cursor=cursor,
        limit=limit,
    )

    response.headers["X-Mock-API"] = "true"
    response.headers["X-Mock-Scenario"] = active_scenario

    validated_page = [
        LearningOutcomeRecord.model_validate(item)
        for item in page
    ]

    return LearningOutcomesResponse(
        source_system=SOURCE_SYSTEM,
        dataset=DATASET,
        schema_version=SCHEMA_VERSION,
        generated_at=datetime.now(timezone.utc),
        data_as_of=_data_as_of(all_records),
        data=validated_page,
        pagination=Pagination(
            returned_records=len(validated_page),
            has_more=has_more,
            next_cursor=next_cursor,
        ),
    )


@app.get(
    "/api/v1/education/teaching-progress",
    response_model=TeachingProgressResponse,
    dependencies=[Depends(require_api_key)],
)
def get_teaching_progress(
    response: Response,
    updated_after: Optional[str] = Query(
        default=None,
        description=(
            "DEMO contract: return records whose updated_at is "
            "strictly newer than this ISO-8601 timestamp."
        ),
    ),
    cursor: Optional[str] = Query(
        default=None,
        description=(
            "Opaque cursor returned by the previous response."
        ),
    ),
    limit: int = Query(
        default=100,
        ge=1,
        le=MAX_LIMIT,
    ),
) -> TeachingProgressResponse:
    all_records = copy.deepcopy(
        TEACHING_BASELINE_RECORDS
    )

    page, has_more, next_cursor = _page_records(
        all_records,
        updated_after=updated_after,
        cursor=cursor,
        limit=limit,
    )

    response.headers["X-Mock-API"] = "true"
    response.headers["X-Mock-Scenario"] = (
        "teaching_baseline"
    )
    response.headers["X-Demo-Contract"] = "true"

    validated_page = [
        TeachingProgressRecord.model_validate(item)
        for item in page
    ]

    return TeachingProgressResponse(
        source_system=SOURCE_SYSTEM,
        dataset=TEACHING_DATASET,
        schema_version=TEACHING_SCHEMA_VERSION,
        generated_at=datetime.now(timezone.utc),
        data_as_of=_data_as_of(all_records),
        data=validated_page,
        pagination=Pagination(
            returned_records=len(validated_page),
            has_more=has_more,
            next_cursor=next_cursor,
        ),
    )


@app.get("/api/v1/kpi/cusc", response_model=KpiCuscResponse,
         dependencies=[Depends(require_api_key)])
def get_kpi_cusc(response: Response, updated_after: Optional[str] = Query(default=None),
                 cursor: Optional[str] = Query(default=None),
                 limit: int = Query(default=100, ge=1, le=MAX_LIMIT)):
    records = copy.deepcopy(KPI_BASELINE_RECORDS)
    page, has_more, next_cursor = _page_records(records, updated_after=updated_after, cursor=cursor, limit=limit)
    response.headers["X-Mock-API"] = "true"
    response.headers["X-Demo-Contract"] = "true"
    return KpiCuscResponse(source_system=SOURCE_SYSTEM, dataset="kpi.cusc", schema_version="1.0-demo",
        generated_at=datetime.now(timezone.utc), data_as_of=_data_as_of(records),
        data=[KpiCuscRecord.model_validate(r) for r in page],
        pagination=Pagination(returned_records=len(page), has_more=has_more, next_cursor=next_cursor))


@app.get("/mock/scenarios")
def list_scenarios():
    return {
        "note": (
            "Test-only Learning Outcomes endpoints. "
            "Do not include /mock/* in the production CTU IOC contract."
        ),
        "scenarios": [
            "baseline",
            "newer_update",
            "soft_delete",
            "new_record",
        ],
    }


@app.post(
    "/mock/scenario/{scenario}",
    response_model=ScenarioResponse,
)
def activate_scenario(
    scenario: str,
) -> ScenarioResponse:
    """
    Reset to the 30-record Learning Outcomes baseline and apply one
    deterministic test mutation.

    This endpoint exists only to test incremental ingestion/update/delete
    behavior. It does not mutate Teaching Progress demo records.
    """
    records = copy.deepcopy(BASELINE_RECORDS)

    if scenario == "baseline":
        note = "30 baseline records restored."

    elif scenario == "newer_update":
        target_id = "DEMO-P001|2025-2026|S2"
        target = next(
            r
            for r in records
            if r["record_id"] == target_id
        )
        target["student_count"] = (
            int(target["student_count"]) + 1
        )
        target["updated_at"] = (
            "2026-09-21T08:00:00+07:00"
        )
        note = (
            f"{target_id}: student_count +1 "
            "with newer updated_at."
        )

    elif scenario == "soft_delete":
        target_id = "DEMO-P001|2025-2026|S2"
        target = next(
            r
            for r in records
            if r["record_id"] == target_id
        )
        target["is_deleted"] = True
        target["updated_at"] = (
            "2026-09-21T08:05:00+07:00"
        )
        note = (
            f"{target_id}: is_deleted=true "
            "with newer updated_at."
        )

    elif scenario == "new_record":
        new_record = {
            "record_id": "DEMO-P011|2025-2026|S2",
            "program_code": "DEMO-P011",
            "program_name": "Chương trình giả lập mới",
            "academic_year": "2025-2026",
            "semester": 2,
            "student_count": 500,
            "passed_course_count": 2100,
            "attempted_course_count": 2500,
            "gpa_point_sum": 1450.0,
            "gpa_student_count": 500,
            "warning_student_count": 18,
            "dropout_risk_student_count": 9,
            "on_track_student_count": 390,
            "progress_evaluated_student_count": 500,
            "updated_at": "2026-09-21T08:10:00+07:00",
            "is_deleted": False,
        }
        LearningOutcomeRecord.model_validate(
            new_record
        )
        records.append(new_record)
        note = (
            "Added deterministic DEMO-P011 record."
        )

    else:
        raise HTTPException(
            status_code=404,
            detail=(
                "Unknown scenario. Use baseline, newer_update, "
                "soft_delete, or new_record."
            ),
        )

    for item in records:
        LearningOutcomeRecord.model_validate(item)

    with STATE_LOCK:
        STATE["scenario"] = scenario
        STATE["records"] = records

    return ScenarioResponse(
        active_scenario=scenario,
        records_loaded=len(records),
        note=note,
    )
