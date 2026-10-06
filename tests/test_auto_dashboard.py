import sys
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from services.auto_dashboard import build_dashboard_spec, profile_records


RECORDS = [
    {
        "ma_chi_tieu": "QTCL-MT01",
        "nhom_don_vi": "QTCL",
        "quy_danh_gia": "Q1/2026",
        "noi_dung_muc_tieu": "Tỷ lệ hoàn thành",
        "muc_dang_ky": 90,
        "muc_dat": 95,
        "ket_qua_he_thong": "ĐẠT",
        "nguyen_nhan": "",
    },
    {
        "ma_chi_tieu": "PM-MT01",
        "nhom_don_vi": "PM",
        "quy_danh_gia": "Q2/2026",
        "noi_dung_muc_tieu": "Tiến độ dự án",
        "muc_dang_ky": 90,
        "muc_dat": 80,
        "ket_qua_he_thong": "KHÔNG ĐẠT",
        "nguyen_nhan": "Chậm dữ liệu",
    },
]


def test_profiles_semantic_roles():
    profiles = {field.name: field for field in profile_records(RECORDS)}
    assert profiles["ma_chi_tieu"].role == "identifier"
    assert profiles["nhom_don_vi"].role == "dimension"
    assert profiles["quy_danh_gia"].role == "time"
    assert profiles["muc_dang_ky"].role == "target"
    assert profiles["muc_dat"].role == "actual"
    assert profiles["ket_qua_he_thong"].role == "status"


def test_builds_ranked_explainable_kpi_dashboard():
    spec = build_dashboard_spec(RECORDS, source_file_id=9)
    chart_ids = {chart["id"] for chart in spec["charts"]}
    assert spec["row_count"] == 2
    assert "target_vs_actual" in chart_ids
    assert "total_records" in chart_ids
    assert "status_distribution" in chart_ids
    assert "status_by_dimension" in chart_ids
    assert all(chart["score"] >= 0.6 for chart in spec["charts"])
    assert all(chart["reason"] for chart in spec["charts"])
    assert spec["dashboard_key"].endswith("-f9")
    decisions = {field["name"]: field["decision"] for field in spec["semantic_fields"]}
    assert decisions["ma_chi_tieu"] == "visualize"


def test_technical_fields_are_not_used_as_business_visuals():
    records = [
        {**RECORDS[0], "source_file_id": 1, "upload_id": 10},
        {**RECORDS[1], "source_file_id": 1, "upload_id": 10},
    ]
    spec = build_dashboard_spec(records, source_file_id=1)
    decisions = {field["name"]: field["decision"] for field in spec["semantic_fields"]}
    assert decisions["source_file_id"] == "technical"
    assert decisions["upload_id"] == "technical"
    assert all("source_file_id" not in chart["fields"] for chart in spec["charts"])


def test_high_cardinality_status_does_not_create_donut():
    records = [{"ma_chi_tieu": f"KPI-{i}", "ket_qua_he_thong": f"STATE-{i}"} for i in range(10)]
    spec = build_dashboard_spec(records)
    assert "status_distribution" not in {chart["id"] for chart in spec["charts"]}


def test_alias_schema_reuses_kpi_domain():
    records = [
        {"ma_kpi": "A", "ke_hoach": 80, "ket_qua_thuc_te": 90, "trang_thai": "ĐẠT"},
        {"ma_kpi": "B", "ke_hoach": 90, "ket_qua_thuc_te": 70, "trang_thai": "KHÔNG ĐẠT"},
    ]
    spec = build_dashboard_spec(records)
    assert spec["dataset_type"] == "KPI"
    assert spec["dashboard_key"].startswith("auto-kpi-")
    assert spec["compatibility"]["level"] == "ALIAS_ONLY"


def test_missing_values_disable_target_actual_chart():
    records = [
        {"ma_chi_tieu": f"KPI-{index}", "muc_dang_ky": None, "muc_dat": index}
        for index in range(10)
    ]
    spec = build_dashboard_spec(records)
    assert "target_vs_actual" not in {chart["id"] for chart in spec["charts"]}


def test_fingerprint_is_stable_when_only_values_change():
    first = build_dashboard_spec([
        {"ma_chi_tieu": "A", "muc_dat": 10},
        {"ma_chi_tieu": "B", "muc_dat": 20},
    ])
    second = build_dashboard_spec([
        {"ma_chi_tieu": "C", "muc_dat": 30},
        {"ma_chi_tieu": "D", "muc_dat": 40},
    ])
    assert first["schema_fingerprint"] == second["schema_fingerprint"]


def test_extended_kpi_fields_generate_new_chart_rules():
    records = []
    for index, month in enumerate(["2026-07", "2026-08", "2026-09"]):
        records.append({
            "ma_chi_tieu": f"DT-Q3-{index}", "nhom_don_vi": "DT",
            "quy_danh_gia": "Q3/2026", "thoi_gian_kpi": month,
            "muc_dang_ky_numeric": 90, "muc_dat_numeric": 92 + index,
            "ket_qua_he_thong": "ĐẠT", "ty_le_hoan_thanh_numeric": 102 + index,
            "so_ho_so": 420 + index, "thoi_gian_xu_ly_tb_gio": 18 - index,
            "diem_hai_long": 4.3 + index / 10, "so_loi": 6 - index,
            "chi_phi_trieu": 128 + index, "nhom_rui_ro": ["Thấp", "Trung bình", "Cao"][index],
        })
    spec = build_dashboard_spec(records, max_charts=12)
    chart_ids = {chart["id"] for chart in spec["charts"]}
    assert "completion_by_unit" in chart_ids
    assert "processing_time_by_unit" in chart_ids
    assert "satisfaction_over_time" in chart_ids
    assert "errors_over_time" in chart_ids
    assert "cost_by_unit" in chart_ids
    assert "risk_distribution" in chart_ids
