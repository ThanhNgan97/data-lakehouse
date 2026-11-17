{{ config(materialized='ephemeral') }}
select *,
    try_cast(regexp_extract(quy_danh_gia, 'Q(\d)/(\d{4})', 2) as integer) * 10
      + try_cast(regexp_extract(quy_danh_gia, 'Q(\d)/(\d{4})', 1) as integer) as quy_danh_gia_sort_key
from {{ source('silver', 'kpi_cusc_master') }}
