{{ config(tags=['kpi'], alias=var('kpi_aliases', {}).get('kpi_chi_tiet_dashboard', 'kpi_chi_tiet_dashboard')) }}
select ma_chi_tieu, nhom_don_vi,
    {{ kpi_department_name('nhom_don_vi') }} as ten_phong_ban,
    quy_danh_gia, noi_dung_muc_tieu, dinh_ky_thu_thap,
    muc_dang_ky, muc_dat, muc_dat_numeric, ket_qua_he_thong,
    nguyen_nhan, hanh_dong_khac_phuc, file_nguon, minh_chung_type, minh_chung_path,
    cast(current_timestamp as timestamp(6) with time zone) as thoi_gian_dong_goi_gold
from {{ ref('stg_kpi') }}
