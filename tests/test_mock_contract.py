import ast
import csv
import hashlib
import json
from copy import deepcopy
from datetime import datetime
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, FormatChecker, ValidationError


ROOT = Path(__file__).resolve().parents[1]

SOURCE_DATA = (
    ROOT
    / "ctu_ioc_mock_api"
    / "app"
    / "data"
    / "learning_outcomes.json"
)

MOCK_MAIN = (
    ROOT
    / "ctu_ioc_mock_api"
    / "app"
    / "main.py"
)

SCHEMA = (
    ROOT
    / "lakehouse"
    / "spark"
    / "contracts"
    / "learning_outcomes.schema.json"
)

REGISTRY = (
    ROOT
    / "lakehouse"
    / "spark"
    / "api_dataset_registry.py"
)

INGESTION = (
    ROOT
    / "lakehouse"
    / "spark"
    / "api_ingestion.py"
)

SILVER = (
    ROOT
    / "lakehouse"
    / "spark"
    / "spark_learning_outcomes_to_silver.py"
)

PREVIEW = (
    ROOT
    / "lakehouse"
    / "spark"
    / "testdata"
    / "bronze_learning_outcomes_demo_preview.csv"
)


EXPECTED_SOURCE_FIELDS = (
    "record_id",
    "program_code",
    "program_name",
    "academic_year",
    "semester",
    "student_count",
    "passed_course_count",
    "attempted_course_count",
    "gpa_point_sum",
    "gpa_student_count",
    "warning_student_count",
    "dropout_risk_student_count",
    "on_track_student_count",
    "progress_evaluated_student_count",
    "updated_at",
    "is_deleted",
)

EXPECTED_SOURCE_TO_CANONICAL = {
    "record_id": "ma_ban_ghi",
    "program_code": "ma_chuong_trinh",
    "program_name": "ten_chuong_trinh",
    "academic_year": "nam_hoc",
    "semester": "hoc_ky",
    "student_count": "so_sinh_vien",
    "passed_course_count": "so_luot_hoc_phan_dat",
    "attempted_course_count": "tong_luot_hoc_phan",
    "gpa_point_sum": "tong_diem_gpa",
    "gpa_student_count": "so_sinh_vien_tinh_gpa",
    "warning_student_count": "so_sinh_vien_canh_bao",
    "dropout_risk_student_count": "so_sinh_vien_nguy_co_nghi_hoc",
    "on_track_student_count": "so_sinh_vien_dung_tien_do",
    "progress_evaluated_student_count": "so_sinh_vien_danh_gia_tien_do",
    "updated_at": "thoi_gian_cap_nhat_nguon",
    "is_deleted": "da_xoa",
}

EXPECTED_METADATA_FIELDS = (
    "_source_system",
    "_source_type",
    "_dataset",
    "_schema_version",
    "_ingestion_mode",
    "_batch_id",
    "_source_updated_at",
    "_ingested_at",
    "_record_checksum",
)

GOLDEN_FIRST_CHECKSUM = (
    "bfe245641d765f19c6249780c59fe3b8"
    "dfc71aa05db13faa253950a4aaedf0a6"
)


def _literal_assignment(path: Path, name: str):
    tree = ast.parse(path.read_text(encoding="utf-8"))

    for node in tree.body:
        if not isinstance(node, (ast.Assign, ast.AnnAssign)):
            continue

        if isinstance(node, ast.Assign):
            targets = node.targets
            value = node.value
        else:
            targets = [node.target]
            value = node.value

        for target in targets:
            if isinstance(target, ast.Name) and target.id == name:
                return ast.literal_eval(value)

    raise AssertionError(f"{name} not found in {path}")


def _load_source_records():
    payload = json.loads(
        SOURCE_DATA.read_text(encoding="utf-8")
    )
    records = payload["data"]

    assert isinstance(records, list)
    return records


def _mock_constant(name: str):
    return _literal_assignment(MOCK_MAIN, name)


def _build_payload():
    records = deepcopy(_load_source_records())

    return {
        "source_system": _mock_constant("SOURCE_SYSTEM"),
        "dataset": _mock_constant("DATASET"),
        "schema_version": _mock_constant("SCHEMA_VERSION"),
        "generated_at": "2026-09-22T00:00:00+07:00",
        "data_as_of": max(
            record["updated_at"]
            for record in records
        ),
        "data": records,
        "pagination": {
            "returned_records": len(records),
            "has_more": False,
            "next_cursor": None,
        },
    }


def _validator():
    schema = json.loads(
        SCHEMA.read_text(encoding="utf-8")
    )

    format_checker = FormatChecker()

    @format_checker.checks(
        "date-time",
        raises=(TypeError, ValueError, AttributeError),
    )
    def strict_iso_datetime(value):
        if not isinstance(value, str):
            return True

        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )
        return parsed.tzinfo is not None

    return Draft202012Validator(
        schema,
        format_checker=format_checker,
    )


def checksum(record):
    """Mirror the Day 3 source-native deterministic checksum."""
    canonical = json.dumps(
        record,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )

    return hashlib.sha256(
        canonical.encode("utf-8")
    ).hexdigest()


def test_active_contract_and_count():
    payload = _build_payload()
    _validator().validate(payload)

    assert payload["source_system"] == "ctu_ioc"
    assert payload["dataset"] == "education.learning_outcomes"
    assert payload["schema_version"] == "2.0"
    assert len(payload["data"]) == 30
    assert payload["pagination"]["returned_records"] == 30


def test_source_native_field_set_is_exact_for_baseline():
    records = _load_source_records()

    assert len(records) == 30
    assert all(
        tuple(record.keys()) == EXPECTED_SOURCE_FIELDS
        for record in records
    )
    assert len({
        record["record_id"]
        for record in records
    }) == 30


def test_registry_mapping_is_complete_and_one_to_one():
    source_fields = _literal_assignment(
        REGISTRY,
        "LEARNING_OUTCOMES_FIELDS",
    )
    mapping = _literal_assignment(
        REGISTRY,
        "LEARNING_OUTCOMES_SOURCE_TO_CANONICAL",
    )

    assert source_fields == EXPECTED_SOURCE_FIELDS
    assert mapping == EXPECTED_SOURCE_TO_CANONICAL
    assert set(mapping) == set(EXPECTED_SOURCE_FIELDS)
    assert len(set(mapping.values())) == 16


def test_all_historical_preview_checksums_match_source_native_records():
    records = _load_source_records()

    with PREVIEW.open(
        "r",
        encoding="utf-8-sig",
        newline="",
    ) as fh:
        preview = {
            row["ma_ban_ghi"]: row
            for row in csv.DictReader(fh)
        }

    assert len(preview) == 30

    mismatches = [
        record["record_id"]
        for record in records
        if preview[record["record_id"]]["_record_checksum"]
        != checksum(record)
    ]

    assert mismatches == []


def test_checksum_is_deterministic_and_preserves_golden_identity():
    source = _load_source_records()[0]

    first = checksum(source)
    second = checksum(dict(source))

    assert first == second
    assert first == GOLDEN_FIRST_CHECKSUM


def test_extra_source_field_is_allowed_by_v2_contract():
    payload = _build_payload()
    evolved = deepcopy(payload)

    evolved["data"][0]["future_source_note"] = "day3-probe"

    _validator().validate(evolved)


def test_extra_source_field_is_not_part_of_canonical_mapping():
    mapping = _literal_assignment(
        REGISTRY,
        "LEARNING_OUTCOMES_SOURCE_TO_CANONICAL",
    )

    assert "future_source_note" not in mapping
    assert set(mapping) == set(EXPECTED_SOURCE_FIELDS)


@pytest.mark.parametrize(
    "mutator",
    [
        lambda p: p.pop("data"),
        lambda p: p["data"][0].pop("record_id"),
        lambda p: p["data"][0].pop("program_code"),
        lambda p: p["data"][0].pop("academic_year"),
        lambda p: p["data"][0].__setitem__("semester", "2"),
        lambda p: p["data"][0].__setitem__(
            "updated_at",
            "not-a-date",
        ),
        lambda p: p["data"][0].__setitem__(
            "student_count",
            "1284",
        ),
        lambda p: p["data"][0].__setitem__(
            "is_deleted",
            "true",
        ),
    ],
)
def test_invalid_contract_fails(mutator):
    broken = _build_payload()
    mutator(broken)

    with pytest.raises(ValidationError):
        _validator().validate(broken)


def test_bronze_metadata_contract_remains_nine_fields():
    ingestion_metadata = _literal_assignment(
        INGESTION,
        "METADATA_COLUMNS",
    )
    silver_metadata = _literal_assignment(
        SILVER,
        "BRONZE_METADATA_FIELDS",
    )

    assert ingestion_metadata == EXPECTED_METADATA_FIELDS
    assert silver_metadata == EXPECTED_METADATA_FIELDS


def test_generic_ingestion_has_no_learning_outcomes_canonical_hardcodes():
    text = INGESTION.read_text(encoding="utf-8")

    forbidden = set(
        EXPECTED_SOURCE_TO_CANONICAL.values()
    )

    remaining = sorted(
        field
        for field in forbidden
        if field in text
    )

    assert remaining == []


@pytest.fixture
def kpi_mock_client(monkeypatch):
    import importlib.util
    import sys
    from fastapi.testclient import TestClient
    spec=importlib.util.spec_from_file_location('kpi_mock_contract_under_test',MOCK_MAIN)
    module=importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules,spec.name,module)
    spec.loader.exec_module(module)
    monkeypatch.setenv('MOCK_AUTH_REQUIRED','true')
    monkeypatch.setenv('MOCK_API_KEY','unit-test-only-key')
    with TestClient(module.app) as client:
        yield client,module


def test_kpi_mock_auth_pagination_schema_and_stable_ids(kpi_mock_client):
    client,module=kpi_mock_client
    url='/api/v1/kpi/cusc'
    assert client.get(url).status_code==401
    assert client.get(url,headers={'Authorization':'Bearer wrong'}).status_code==401
    headers={'Authorization':'Bearer unit-test-only-key'}
    schema=json.loads((ROOT/'lakehouse/spark/contracts/kpi_cusc.schema.json').read_text(encoding='utf-8'))
    validator=Draft202012Validator(schema,format_checker=FormatChecker())
    rows=[];cursor=None;seen=set();as_of=None
    while True:
        params={'limit':5}
        if cursor:params['cursor']=cursor
        response=client.get(url,params=params,headers=headers)
        assert response.status_code==200
        payload=response.json();validator.validate(payload)
        assert response.headers['X-Demo-Contract']=='true'
        if as_of is None:as_of=payload['data_as_of']
        assert payload['data_as_of']==as_of
        rows.extend(payload['data'])
        assert payload['pagination']['returned_records']==len(payload['data'])
        if not payload['pagination']['has_more']:break
        cursor=payload['pagination']['next_cursor'];assert cursor and cursor not in seen;seen.add(cursor)
    assert len(rows)==28
    assert len({r['record_id'] for r in rows})==28
    assert len({(r['ma_chi_tieu'],r['quy_danh_gia']) for r in rows})==28
    again=client.get(url,headers=headers).json()['data']
    assert rows==again
    assert all(r['is_deleted'] is False for r in rows)


def test_kpi_mock_incremental_and_invalid_cursors(kpi_mock_client):
    client,module=kpi_mock_client
    headers={'Authorization':'Bearer unit-test-only-key'}
    url='/api/v1/kpi/cusc'
    payload=client.get(url,headers=headers).json()
    response=client.get(url,params={'updated_after':payload['data_as_of']},headers=headers)
    assert response.status_code==200 and response.json()['data']==[]
    for params in ({'cursor':'invalid'},{'updated_after':'2026-11-03T00:00:00'},{'limit':0}):
        assert client.get(url,params=params,headers=headers).status_code in (400,422)


def test_kpi_mock_refuses_delete_invalid_quarter_and_naive_time(kpi_mock_client):
    from pydantic import ValidationError as ModelError
    client,module=kpi_mock_client
    row=deepcopy(module.KPI_BASELINE_RECORDS[0])
    for fields in ({'is_deleted':True},{'quy_danh_gia':'Q5/2026'},{'updated_at':'2026-11-03T00:00:00'},{'muc_dat_numeric':float('inf')}):
        invalid=dict(row,**fields)
        with pytest.raises(ModelError):module.KpiCuscRecord.model_validate(invalid)
