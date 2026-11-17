{{ config(tags=['kpi'], alias=var('kpi_aliases', {}).get('kpi_so_sanh_ky', 'kpi_so_sanh_ky')) }}
with history as (
    select *,
        lag(quy_danh_gia) over (partition by ma_chi_tieu order by quy_danh_gia_sort_key nulls first) as quy_danh_gia_ky_truoc,
        lag(muc_dat_numeric) over (partition by ma_chi_tieu order by quy_danh_gia_sort_key nulls first) as muc_dat_numeric_ky_truoc
    from {{ ref('stg_kpi') }}
)
select ma_chi_tieu, nhom_don_vi, {{ kpi_department_name('nhom_don_vi') }} as ten_phong_ban,
    quy_danh_gia, muc_dat_numeric, quy_danh_gia_ky_truoc, muc_dat_numeric_ky_truoc,
    case when muc_dat_numeric_ky_truoc is not null and muc_dat_numeric_ky_truoc <> 0
        then round((muc_dat_numeric - muc_dat_numeric_ky_truoc) / muc_dat_numeric_ky_truoc * 100, 2)
        else cast(null as double) end as tang_truong_phan_tram,
    cast(current_timestamp as timestamp(6) with time zone) as thoi_gian_dong_goi_gold
from history
