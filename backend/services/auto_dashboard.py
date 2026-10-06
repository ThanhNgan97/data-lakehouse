"""Data-driven, explainable automatic dashboard specification engine."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime
import hashlib
import json
import math
from numbers import Number
import re
import statistics
import unicodedata
from typing import Any


MISSING = {"", "n/a", "na", "null", "none", "--", "chua co du lieu", "khong co du lieu"}
CANONICAL_ROLES = {
    "ma_chi_tieu": "identifier", "nhom_don_vi": "dimension", "ten_phong_ban": "dimension",
    "quy_danh_gia": "time", "dinh_ky_thu_thap": "dimension",
    "muc_dang_ky_numeric": "target", "muc_dat_numeric": "actual",
    "muc_dang_ky": "target", "muc_dat": "actual", "ket_qua_he_thong": "status",
    "thoi_gian_kpi": "time", "ty_le_hoan_thanh_numeric": "measure",
    "so_ho_so": "measure", "thoi_gian_xu_ly_tb_gio": "measure",
    "diem_hai_long": "measure", "so_loi": "measure", "chi_phi_trieu": "measure",
    "nhom_rui_ro": "dimension", "ghi_chu": "description",
    "noi_dung_muc_tieu": "description", "nguyen_nhan": "description",
    "hanh_dong_khac_phuc": "description", "file_nguon": "dimension",
    "source_file_id": "provenance", "upload_id": "provenance",
    "source_checksum_sha256": "provenance", "checksum_sha256": "provenance",
    "dataset_type": "provenance", "minh_chung_type": "provenance",
    "minh_chung_path": "provenance", "thoi_gian_dong_goi_gold": "provenance",
}
ALIASES = {
    "ma_chi_tieu": ("ma_chi_tieu", "ma_kpi", "kpi_code", "indicator_code"),
    "nhom_don_vi": ("nhom_don_vi", "don_vi", "phong_ban", "department", "unit"),
    "quy_danh_gia": ("quy_danh_gia", "ky_danh_gia", "quy", "period", "quarter"),
    "muc_dang_ky_numeric": ("muc_dang_ky_numeric", "muc_dang_ky", "ke_hoach", "target", "plan"),
    "muc_dat_numeric": ("muc_dat_numeric", "muc_dat", "thuc_te", "ket_qua_thuc_te", "actual", "achieved"),
    "ket_qua_he_thong": ("ket_qua_he_thong", "ket_qua", "trang_thai", "status", "result"),
    "noi_dung_muc_tieu": ("noi_dung_muc_tieu", "noi_dung", "mo_ta", "description"),
    "source_file_id": ("source_file_id",), "upload_id": ("upload_id",),
    "source_checksum_sha256": ("source_checksum_sha256",), "checksum_sha256": ("checksum_sha256",),
    "dataset_type": ("dataset_type",), "minh_chung_type": ("minh_chung_type",),
    "minh_chung_path": ("minh_chung_path",), "thoi_gian_dong_goi_gold": ("thoi_gian_dong_goi_gold",),
}


def normalize_text(value: Any) -> str:
    text = unicodedata.normalize("NFKD", str(value).strip().lower())
    return "".join(ch for ch in text if not unicodedata.combining(ch)).replace("đ", "d")


def normalize_name(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", normalize_text(value)).strip("_")


def is_missing(value: Any) -> bool:
    return value is None or normalize_text(value) in MISSING


def numeric_value(value: Any) -> float | None:
    if is_missing(value) or isinstance(value, bool):
        return None
    if isinstance(value, Number):
        return float(value)
    cleaned = normalize_text(value).replace("%", "").replace(" ", "")
    if cleaned.count(",") == 1 and "." not in cleaned:
        cleaned = cleaned.replace(",", ".")
    cleaned = re.sub(r"[^0-9.+-]", "", cleaned)
    try:
        return float(cleaned)
    except (TypeError, ValueError):
        return None


def looks_like_time(value: Any) -> bool:
    if isinstance(value, (date, datetime)):
        return True
    text = normalize_text(value)
    return bool(re.search(r"(?:q[1-4][/-]\d{4}|(?:thang|t)\s*\d{1,2}[/-]\d{4}|\d{4}[-/]\d{1,2})", text))


@dataclass(frozen=True)
class FieldProfile:
    name: str
    canonical_name: str | None
    data_type: str
    role: str
    cardinality: int
    null_count: int
    null_ratio: float
    valid_ratio: float
    unique_ratio: float
    numeric_parse_ratio: float
    datetime_parse_ratio: float
    minimum: float | None
    maximum: float | None
    mean: float | None
    variance: float | None
    top_values: list[dict[str, Any]]
    sample_values: list[Any]
    type_confidence: float
    role_confidence: float
    evidence: list[str]


def canonical_field(name: str) -> tuple[str | None, float]:
    normalized = normalize_name(name)
    if normalized in CANONICAL_ROLES:
        return normalized, 1.0
    for canonical, aliases in ALIASES.items():
        normalized_aliases = [normalize_name(alias) for alias in aliases]
        if normalized == normalize_name(canonical):
            return canonical, 1.0
        if normalized in normalized_aliases:
            return canonical, 0.9
    return None, 0.0


def _profile_field(name: str, values: list[Any]) -> FieldProfile:
    present = [value for value in values if not is_missing(value)]
    cardinality = len({str(value) for value in present})
    numeric = [number for value in present if (number := numeric_value(value)) is not None]
    time_count = sum(looks_like_time(value) for value in present)
    numeric_ratio = len(numeric) / len(present) if present else 0.0
    time_ratio = time_count / len(present) if present else 0.0
    if present and numeric_ratio >= 0.9:
        data_type, type_confidence = "numeric", numeric_ratio
    elif present and time_ratio >= 0.8:
        data_type, type_confidence = "datetime", time_ratio
    elif present and all(isinstance(value, bool) for value in present):
        data_type, type_confidence = "boolean", 1.0
    elif present:
        data_type, type_confidence = "string", 0.9
    else:
        data_type, type_confidence = "unknown", 0.0

    canonical, mapping_confidence = canonical_field(name)
    evidence: list[str] = []
    if canonical:
        role = CANONICAL_ROLES[canonical]
        role_confidence = mapping_confidence
        evidence.append(f"mapped to canonical field {canonical}")
    elif data_type == "datetime":
        role, role_confidence = "time", time_ratio
        evidence.append(f"{time_ratio:.0%} values match a time pattern")
    elif data_type == "numeric":
        role, role_confidence = "measure", min(0.8, numeric_ratio)
        evidence.append(f"{numeric_ratio:.0%} values are numeric")
    elif cardinality and cardinality <= 30:
        role, role_confidence = "dimension", 0.65
        evidence.append(f"low cardinality ({cardinality})")
    else:
        role, role_confidence = "description", 0.6
        evidence.append("free-form or high-cardinality text")

    counts: dict[str, int] = {}
    for value in present:
        key = str(value)
        counts[key] = counts.get(key, 0) + 1
    top_values = [{"value": key, "count": count} for key, count in sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:10]]
    variance = statistics.pvariance(numeric) if len(numeric) > 1 else (0.0 if numeric else None)
    row_count = len(values)
    return FieldProfile(
        name=name, canonical_name=canonical, data_type=data_type, role=role,
        cardinality=cardinality, null_count=row_count - len(present),
        null_ratio=round((row_count - len(present)) / row_count, 4) if row_count else 1.0,
        valid_ratio=round(len(present) / row_count, 4) if row_count else 0.0,
        unique_ratio=round(cardinality / len(present), 4) if present else 0.0,
        numeric_parse_ratio=round(numeric_ratio, 4), datetime_parse_ratio=round(time_ratio, 4),
        minimum=min(numeric) if numeric else None, maximum=max(numeric) if numeric else None,
        mean=round(statistics.fmean(numeric), 4) if numeric else None,
        variance=round(variance, 4) if variance is not None else None,
        top_values=top_values, sample_values=present[:5],
        type_confidence=round(type_confidence, 4), role_confidence=round(role_confidence, 4),
        evidence=evidence,
    )


def profile_records(records: list[dict[str, Any]]) -> list[FieldProfile]:
    columns = [
        key for key in dict.fromkeys(key for row in records for key in row)
        if any(not is_missing(row.get(key)) for row in records)
    ]
    return [_profile_field(column, [row.get(column) for row in records]) for column in columns]


def classify_dataset(profiles: list[FieldProfile]) -> dict[str, Any]:
    canonical = {profile.canonical_name for profile in profiles if profile.canonical_name}
    has_identifier = "ma_chi_tieu" in canonical
    has_actual = bool(canonical & {"muc_dat", "muc_dat_numeric"})
    matched = int(has_identifier) + int(has_actual)
    optional = len(canonical & {"nhom_don_vi", "quy_danh_gia", "muc_dang_ky_numeric", "ket_qua_he_thong"})
    score = min(1.0, matched * 0.4 + optional * 0.05)
    dataset_type = "KPI" if has_identifier and has_actual and score >= 0.8 else "UNKNOWN"
    return {
        "dataset_type": dataset_type, "confidence": round(score, 4),
        "requires_review": dataset_type == "UNKNOWN",
        "matched_fields": sorted(field for field in canonical if field),
        "candidate_types": [{"type": "KPI", "score": round(score, 4)}],
    }


def schema_compatibility(profiles: list[FieldProfile], dataset_type: str) -> dict[str, Any]:
    if dataset_type != "KPI":
        return {"level": "BREAKING", "missing_required": [], "new_fields": [], "reason": "Unknown dataset type"}
    canonical = {profile.canonical_name for profile in profiles if profile.canonical_name}
    missing = []
    if "ma_chi_tieu" not in canonical:
        missing.append("ma_chi_tieu")
    if not canonical & {"muc_dat", "muc_dat_numeric"}:
        missing.append("muc_dat|muc_dat_numeric")
    recognized_source = {profile.name for profile in profiles if profile.canonical_name}
    new_fields = sorted(profile.name for profile in profiles if profile.name not in recognized_source)
    alias_used = any(profile.canonical_name and normalize_name(profile.name) != profile.canonical_name for profile in profiles)
    if missing:
        level = "BREAKING"
    elif new_fields:
        level = "ADDITIVE"
    elif alias_used:
        level = "ALIAS_ONLY"
    else:
        level = "COMPATIBLE"
    return {"level": level, "missing_required": missing, "new_fields": new_fields, "reason": "Schema compared with KPI canonical contract"}


def _score(*, semantic: float, type_confidence: float, completeness: float,
           cardinality: float, relationship: float) -> float:
    return round(0.25 * semantic + 0.20 * type_confidence + 0.20 * completeness + 0.15 * cardinality + 0.20 * relationship, 4)


def _chart(chart_id: str, chart_type: str, title: str, fields: list[FieldProfile],
           cardinality_score: float, relationship: float, reason: list[str], **extra) -> dict[str, Any] | None:
    if not fields:
        return None
    completeness = sum(profile.valid_ratio for profile in fields) / len(fields)
    semantic = sum(profile.role_confidence for profile in fields) / len(fields)
    type_confidence = sum(profile.type_confidence for profile in fields) / len(fields)
    score = _score(semantic=semantic, type_confidence=type_confidence, completeness=completeness,
                   cardinality=cardinality_score, relationship=relationship)
    if score < 0.6:
        return None
    return {"id": chart_id, "chart_type": chart_type, "title": title, "score": score,
            "fields": [field.name for field in fields], "reason": reason, **extra}


def build_dashboard_spec(records: list[dict[str, Any]], dataset: str = "gold.kpi_chi_tiet_dashboard",
                         max_charts: int = 12, source_file_id: int | None = None) -> dict[str, Any]:
    profiles = profile_records(records)
    classification = classify_dataset(profiles)
    compatibility = schema_compatibility(profiles, classification["dataset_type"])
    by_role: dict[str, list[FieldProfile]] = {}
    for profile in profiles:
        by_role.setdefault(profile.role, []).append(profile)
    by_name = {profile.name: profile for profile in profiles}

    candidates: list[dict[str, Any]] = []
    identifiers = by_role.get("identifier", [])
    if identifiers:
        chart = _chart("total_records", "big_number", "Tổng số KPI", [identifiers[0]], 1.0, 0.95,
                       ["Identifier is suitable for counting records"], metric=f"COUNT({identifiers[0].name})")
        if chart: candidates.append(chart)

    statuses = by_role.get("status", [])
    if statuses and 2 <= statuses[0].cardinality <= 6 and statuses[0].null_ratio <= 0.7:
        chart = _chart("status_distribution", "donut", "Phân bố trạng thái", [statuses[0]], 1.0, 0.9,
                       [f"Status has {statuses[0].cardinality} categories"], metric="COUNT(*)", dimensions=[statuses[0].name])
        if chart: candidates.append(chart)

    dimensions = sorted(
        [field for field in by_role.get("dimension", []) if 2 <= field.cardinality <= 30 and field.valid_ratio >= 0.6],
        key=lambda field: (
            field.name not in {"nhom_don_vi", "ten_phong_ban"},
            -field.role_confidence,
            field.cardinality,
        ),
    )
    if dimensions and statuses:
        chart = _chart("status_by_dimension", "stacked_bar", "Trạng thái KPI theo đơn vị",
                       [dimensions[0], statuses[0]], 0.9, 0.95,
                       ["Dimension and status form a meaningful grouped comparison"],
                       metric="COUNT(*)", dimensions=[dimensions[0].name, statuses[0].name])
        if chart: candidates.append(chart)

    times = by_role.get("time", [])
    actuals = sorted(
        by_role.get("actual", []) or by_role.get("measure", []),
        key=lambda field: (not field.name.endswith("_numeric"), field.data_type != "numeric", -field.valid_ratio),
    )
    if times and actuals and times[0].cardinality >= 2 and (actuals[0].variance or 0) > 0:
        chart = _chart("measure_over_time", "line", "Xu hướng KPI theo thời gian", [times[0], actuals[0]], 0.9, 0.9,
                       ["At least two time periods", "Numeric measure has non-zero variance"],
                       metric=f"AVG({actuals[0].name})", dimensions=[times[0].name])
        if chart: candidates.append(chart)

    targets = sorted(
        by_role.get("target", []),
        key=lambda field: (not field.name.endswith("_numeric"), field.data_type != "numeric", -field.valid_ratio),
    )
    if targets and actuals:
        paired = sum(not is_missing(row.get(targets[0].name)) and not is_missing(row.get(actuals[0].name)) for row in records)
        paired_ratio = paired / len(records) if records else 0.0
        if paired_ratio >= 0.6 and ((targets[0].variance or 0) > 0 or (actuals[0].variance or 0) > 0):
            group = times[0] if times else (dimensions[0] if dimensions else None)
            fields = ([group] if group else []) + [targets[0], actuals[0]]
            chart = _chart("target_vs_actual", "grouped_bar", "Mức đăng ký và mức đạt", fields, 0.9, paired_ratio,
                           [f"Target/actual paired completeness is {paired_ratio:.0%}"],
                           dimensions=[group.name] if group else [], metrics=[f"AVG({targets[0].name})", f"AVG({actuals[0].name})"])
            if chart: candidates.append(chart)

    unit = by_name.get("nhom_don_vi")
    extended_rules = [
        ("completion_by_unit", "grouped_bar", "Tỷ lệ hoàn thành theo đơn vị",
         "ty_le_hoan_thanh_numeric", unit, "AVG", "Average completion rate by unit"),
        ("processing_time_by_unit", "grouped_bar", "Thời gian xử lý theo đơn vị",
         "thoi_gian_xu_ly_tb_gio", unit, "AVG", "Average processing hours by unit"),
        ("cost_by_unit", "grouped_bar", "Chi phí theo đơn vị",
         "chi_phi_trieu", unit, "SUM", "Total cost by unit"),
    ]
    for chart_id, chart_type, title, measure_name, group, aggregate, reason in extended_rules:
        measure = by_name.get(measure_name)
        if measure and group and measure.valid_ratio >= 0.6:
            chart = _chart(
                chart_id, chart_type, title, [group, measure], 0.9, 0.9, [reason],
                metric=f"{aggregate}({measure.name})", dimensions=[group.name],
            )
            if chart: candidates.append(chart)

    row_time = by_name.get("thoi_gian_kpi") or (times[0] if times else None)
    for chart_id, title, measure_name, aggregate in [
        ("satisfaction_over_time", "Điểm hài lòng theo thời gian", "diem_hai_long", "AVG"),
        ("errors_over_time", "Số lỗi theo thời gian", "so_loi", "SUM"),
    ]:
        measure = by_name.get(measure_name)
        if measure and row_time and row_time.cardinality >= 2 and measure.valid_ratio >= 0.6:
            chart = _chart(
                chart_id, "line", title, [row_time, measure], 0.9, 0.9,
                ["Time and numeric measure support a trend"],
                metric=f"{aggregate}({measure.name})", dimensions=[row_time.name],
            )
            if chart: candidates.append(chart)

    risk = by_name.get("nhom_rui_ro")
    if risk and 2 <= risk.cardinality <= 10:
        chart = _chart(
            "risk_distribution", "donut", "Phân bố nhóm rủi ro", [risk], 1.0, 0.9,
            ["Risk is a low-cardinality business dimension"],
            metric="COUNT(*)", dimensions=[risk.name],
        )
        if chart: candidates.append(chart)

    raw_names = {profile.name for profile in profiles if not profile.name.endswith("_numeric")}
    detail = [
        profile for profile in profiles
        if profile.role in {"identifier", "description", "target", "actual", "status", "time"}
        and not (profile.name.endswith("_numeric") and profile.name.removesuffix("_numeric") in raw_names)
    ][:10]
    chart = _chart("detail_table", "table", "Chi tiết KPI", detail, 1.0, 0.85,
                   ["Raw business fields support audit and drill-down"])
    if chart: candidates.append(chart)

    candidates.sort(key=lambda item: (-item["score"], item["id"]))
    schema_shape = [{"field": p.canonical_name or normalize_name(p.name), "type": p.data_type, "role": p.role} for p in profiles]
    fingerprint = hashlib.sha256(json.dumps(sorted(schema_shape, key=lambda item: item["field"]), sort_keys=True).encode()).hexdigest()
    quality = round(sum(profile.valid_ratio for profile in profiles) / len(profiles), 4) if profiles else 0.0
    warnings = []
    if classification["requires_review"]: warnings.append("Dataset type requires review")
    if compatibility["level"] == "BREAKING": warnings.append("Schema is incompatible with the canonical contract")
    filters = [p.name for p in profiles if p.role in {"dimension", "status", "time"} and p.cardinality <= 100]
    dataset_type = classification["dataset_type"]
    source_suffix = f"-f{source_file_id}" if source_file_id is not None else ""
    dashboard_key = f"auto-{dataset_type.lower()}-{fingerprint[:12]}{source_suffix}" if dataset_type != "UNKNOWN" else None
    selected_charts = candidates[:max_charts]
    semantic_fields = []
    chart_fields = {name for chart in selected_charts for name in chart.get("fields", [])}
    for profile in profiles:
        is_technical = profile.role == "provenance"
        is_filter = profile.name in filters
        is_chart_field = profile.name in chart_fields
        if is_technical:
            decision, reason = "technical", "Lineage field; not shown as business data"
        elif profile.role == "description":
            decision, reason = "detail_only", "Free-form text is useful for drill-down, not aggregation"
        elif is_chart_field:
            decision, reason = "visualize", f"Used as {profile.role} with {profile.valid_ratio:.0%} completeness"
        elif is_filter:
            decision, reason = "filter", f"Low-cardinality {profile.role} suitable for filtering"
        else:
            decision, reason = "exclude", "Insufficient analytical meaning, completeness, or variation"
        semantic_fields.append({
            "name": profile.name, "role": profile.role, "decision": decision,
            "reason": reason, "valid_ratio": profile.valid_ratio, "cardinality": profile.cardinality,
        })
    return {
        "spec_version": "1.1", "dataset": dataset, "dataset_type": classification["dataset_type"],
        "dashboard_key": dashboard_key,
        "source_file_id": source_file_id, "row_count": len(records), "quality_score": quality,
        "schema_fingerprint": fingerprint, "classification": classification,
        "compatibility": compatibility, "fields": [asdict(profile) for profile in profiles],
        "filters": filters, "semantic_fields": semantic_fields,
        "charts": selected_charts, "warnings": warnings,
    }


def registry_scope(dataset_type: str, schema_fingerprint: str, source_file_id: int | None = None) -> str:
    """Stable registry identity for one source file and its analyzed schema."""
    suffix = f":f{source_file_id}" if source_file_id is not None else ""
    return f"{dataset_type}@{schema_fingerprint[:12]}{suffix}"
