import json
import sys
from pathlib import Path


SPARK_DIR = Path(__file__).resolve().parents[1] / "lakehouse" / "spark"
sys.path.insert(0, str(SPARK_DIR))

from kpi_dynamic_schema import (
    KPI_ALIASES, KPI_CANONICAL_FIELDS, ExtractionEnvelope,
    separate_fields, stable_hash, stable_json, validate_envelope,
)


def test_unknown_field_is_preserved_without_promotion():
    raw = {
        "ma_chi_tieu": "HT-MT01",
        "muc_dat": "95%",
        "muc_do_anh_huong": "Cao",
        "chi_so_moi": 87,
    }
    envelope = separate_fields(raw, KPI_CANONICAL_FIELDS, KPI_ALIASES)

    assert envelope.canonical_fields == {"ma_chi_tieu": "HT-MT01", "muc_dat": "95%"}
    assert envelope.extra_fields == {"muc_do_anh_huong": "Cao", "chi_so_moi": 87}
    validate_envelope(envelope)


def test_existing_extended_kpi_fields_remain_canonical_for_q3_regression():
    raw = {
        "ma_chi_tieu": "DV-01",
        "diem_hai_long": 4.4,
        "so_loi": 18,
        "chi_phi_trieu": 260,
        "nhom_rui_ro": "Thap",
    }
    envelope = separate_fields(raw, KPI_CANONICAL_FIELDS, KPI_ALIASES)

    assert envelope.canonical_fields == raw
    assert envelope.extra_fields == {}
    validate_envelope(envelope)


def test_alias_maps_to_canonical_and_keeps_source_lineage():
    envelope = separate_fields({"actual": 95}, KPI_CANONICAL_FIELDS, KPI_ALIASES)

    assert envelope.canonical_fields == {"muc_dat": 95}
    assert envelope.extra_fields == {}
    assert envelope.field_mappings[0].source_field == "actual"
    assert envelope.field_mappings[0].canonical_field == "muc_dat"
    assert envelope.field_mappings[0].mapping_type == "ALIAS"


def test_duplicate_alias_values_are_allowed_with_full_lineage():
    envelope = separate_fields(
        {"actual": 95, "ket_qua_thuc_te": 95},
        KPI_CANONICAL_FIELDS,
        KPI_ALIASES,
    )

    assert envelope.canonical_fields["muc_dat"] == 95
    assert envelope.mapping_conflicts == []
    assert {mapping.source_field for mapping in envelope.field_mappings} == {
        "actual", "ket_qua_thuc_te",
    }


def test_conflicting_alias_values_are_quarantined_not_overwritten():
    envelope = separate_fields(
        {"actual": 95, "ket_qua_thuc_te": 90},
        KPI_CANONICAL_FIELDS,
        KPI_ALIASES,
    )

    assert "muc_dat" not in envelope.canonical_fields
    assert len(envelope.mapping_conflicts) == 1
    assert envelope.mapping_conflicts[0].reason == "MULTIPLE_SOURCE_VALUE_CONFLICT"
    assert envelope.mapping_conflicts[0].source_values == [95, 90]


def test_stable_serialization_and_hash_ignore_dictionary_order():
    first = {"b": 2, "a": {"y": 2, "x": 1}}
    second = {"a": {"x": 1, "y": 2}, "b": 2}

    assert stable_json(first) == stable_json(second)
    assert stable_hash(first) == stable_hash(second)


def test_storage_columns_are_replayable_json():
    envelope = separate_fields(
        {"ma_chi_tieu": "KPI-01", "field_moi": "value"},
        KPI_CANONICAL_FIELDS,
        KPI_ALIASES,
    )
    stored = envelope.storage_columns()

    assert json.loads(stored["raw_record_json"])["field_moi"] == "value"
    assert json.loads(stored["extra_fields_json"]) == {"field_moi": "value"}
    assert json.loads(stored["field_mappings_json"])[0]["source_field"] == "ma_chi_tieu"
    assert stored["raw_record_hash"] == envelope.raw_record_hash


def test_envelope_validator_rejects_lost_source_field():
    envelope = ExtractionEnvelope(
        raw_record={"ma_chi_tieu": "KPI-01", "lost": 1},
        canonical_fields={"ma_chi_tieu": "KPI-01"},
        extra_fields={},
        field_mappings=[],
    )

    try:
        validate_envelope(envelope)
    except ValueError as exc:
        assert "missing" in str(exc)
    else:
        raise AssertionError("Envelope validation should reject an uncovered raw key")
