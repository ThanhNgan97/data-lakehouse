{{ config(tags=['kpi'], alias=var('kpi_aliases', {}).get('dm_chi_tieu', 'dm_chi_tieu')) }}
-- The mandatory grain test refuses conflicting descriptions; never choose an arbitrary first value.
with dictionary as (
    select ma_chi_tieu, nhom_don_vi, min(noi_dung_muc_tieu) as noi_dung_muc_tieu,
        min(row(quy_danh_gia_sort_key, quy_danh_gia)) as first_period,
        max(row(quy_danh_gia_sort_key, quy_danh_gia)) as last_period
    from {{ ref('stg_kpi') }} group by ma_chi_tieu, nhom_don_vi
)
select ma_chi_tieu, nhom_don_vi, {{ kpi_department_name('nhom_don_vi') }} as ten_phong_ban,
    noi_dung_muc_tieu, first_period[2] as ky_dau_tien_xuat_hien, last_period[2] as ky_gan_nhat_cap_nhat,
    'lakehouse.gold.kpi_chi_tiet_dashboard' as nguon_bang_chi_tiet,
    'lakehouse.gold.kpi_tong_hop_don_vi' as nguon_bang_tong_hop,
    'lakehouse.gold.kpi_so_sanh_ky' as nguon_bang_so_sanh_ky,
    'ma_chi_tieu' as cot_khoa_join,
    cast(current_timestamp as timestamp(6) with time zone) as thoi_gian_dong_goi_gold
from dictionary
