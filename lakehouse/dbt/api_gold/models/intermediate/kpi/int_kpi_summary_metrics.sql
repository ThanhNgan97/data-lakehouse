{{ config(materialized='ephemeral') }}
with totals as (
    select quy_danh_gia, nhom_don_vi,
        count(*) as tong_chi_tieu_danh_gia,
        count(*) as total_records,
        count_if(ket_qua_he_thong = 'ĐẠT') as so_chi_tieu_dat,
        count_if(ket_qua_he_thong = 'KHÔNG ĐẠT') as so_chi_tieu_khong_dat,
        round(sum(coalesce(muc_dat_numeric, cast(0 as double))), 2) as sum_muc_dat_numeric,
        round(avg(coalesce(muc_dat_numeric, cast(0 as double))), 2) as avg_muc_dat_numeric
    from {{ ref('stg_kpi') }}
    where ket_qua_he_thong <> 'CHƯA ĐẾN KỲ ĐÁNH GIÁ'
    group by quy_danh_gia, nhom_don_vi
), ratios as (
    select *, round(cast(so_chi_tieu_dat as double) / tong_chi_tieu_danh_gia * 100, 2)
        as ty_le_hoan_thanh_phan_tram
    from totals
)
select *, percent_rank() over (order by ty_le_hoan_thanh_phan_tram desc) as p_rank
from ratios
