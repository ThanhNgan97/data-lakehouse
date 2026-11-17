with source_counts as (
    select count(*) as n,
        count_if(ket_qua_he_thong <> 'CHƯA ĐẾN KỲ ĐÁNH GIÁ') as evaluated,
        count_if(ket_qua_he_thong = 'ĐẠT') as passed,
        count_if(ket_qua_he_thong = 'KHÔNG ĐẠT') as failed
    from {{ source('silver', 'kpi_cusc_master') }}
), summary_counts as (
    select coalesce(sum(tong_chi_tieu_danh_gia), 0) as evaluated,
        coalesce(sum(so_chi_tieu_dat), 0) as passed, coalesce(sum(so_chi_tieu_khong_dat), 0) as failed
    from {{ ref('kpi_tong_hop_don_vi') }}
)
select 'counts' as rule from source_counts s cross join summary_counts g
where s.n = 0 or s.evaluated = 0 or s.evaluated <> g.evaluated or s.passed <> g.passed or s.failed <> g.failed
   or s.n <> (select count(*) from {{ ref('kpi_chi_tiet_dashboard') }})
   or s.n <> (select count(*) from {{ ref('kpi_so_sanh_ky') }})
   or (select count(*) from {{ ref('dm_chi_tieu') }}) <>
      (select count(*) from (select ma_chi_tieu, nhom_don_vi from {{ source('silver', 'kpi_cusc_master') }} group by 1,2))
