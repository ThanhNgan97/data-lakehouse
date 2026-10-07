"""Versioned compatibility mapping for the KPI fields supported today."""

KPI_CANONICAL_FIELDS = {
    "ma_chi_tieu", "nhom_don_vi", "quy_danh_gia", "noi_dung_muc_tieu", "dinh_ky_thu_thap",
    "muc_dang_ky", "muc_dang_ky_numeric", "muc_dat", "muc_dat_numeric",
    "ket_qua_he_thong", "nguyen_nhan",
    "hanh_dong_khac_phuc", "thoi_gian_kpi", "ty_le_hoan_thanh_numeric",
    "so_ho_so", "thoi_gian_xu_ly_tb_gio", "diem_hai_long", "so_loi",
    "chi_phi_trieu", "nhom_rui_ro", "ghi_chu",
}

KPI_ALIASES = {
    "ma_kpi": "ma_chi_tieu", "kpi_code": "ma_chi_tieu", "indicator_code": "ma_chi_tieu",
    "quy": "quy_danh_gia", "ky_danh_gia": "quy_danh_gia", "period": "quy_danh_gia",
    "target": "muc_dang_ky", "plan": "muc_dang_ky", "ke_hoach": "muc_dang_ky",
    "actual": "muc_dat", "actual_value": "muc_dat", "ket_qua_thuc_te": "muc_dat",
    "gia_tri_dat": "muc_dat", "status": "ket_qua_he_thong",
    "trang_thai": "ket_qua_he_thong", "result": "ket_qua_he_thong",
    "description": "noi_dung_muc_tieu", "noi_dung": "noi_dung_muc_tieu",
}

REQUIRED_KPI_FIELDS = {"ma_chi_tieu"}
