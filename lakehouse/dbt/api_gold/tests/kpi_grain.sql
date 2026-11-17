-- Depends on all outputs so dbt build cannot pass without evaluating the complete bundle.
with failures as (
    select 'source_key' as rule from {{ source('silver', 'kpi_cusc_master') }}
    group by ma_chi_tieu, quy_danh_gia having count(*) > 1 or ma_chi_tieu is null or quy_danh_gia is null
    union all
    select 'ambiguous_description' from {{ source('silver', 'kpi_cusc_master') }}
    group by ma_chi_tieu, nhom_don_vi having count(distinct noi_dung_muc_tieu) > 1
    union all
    select 'invalid_period' from {{ ref('stg_kpi') }}
    where not regexp_like(quy_danh_gia, '^Q[1-4]/[0-9]{4}$')
    union all
    select 'summary_key' from {{ ref('kpi_tong_hop_don_vi') }}
    group by quy_danh_gia, nhom_don_vi having count(*) > 1
    union all
    select 'detail_key' from {{ ref('kpi_chi_tiet_dashboard') }}
    group by ma_chi_tieu, quy_danh_gia having count(*) > 1
    union all
    select 'comparison_key' from {{ ref('kpi_so_sanh_ky') }}
    group by ma_chi_tieu, quy_danh_gia having count(*) > 1
    union all
    select 'dictionary_key' from {{ ref('dm_chi_tieu') }}
    group by ma_chi_tieu, nhom_don_vi having count(*) > 1
)
select * from failures
