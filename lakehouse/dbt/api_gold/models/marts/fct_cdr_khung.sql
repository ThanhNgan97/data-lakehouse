{{ config(alias=var('cdr_khung_alias', 'cdr_khung')) }}

select
    "cdr_khung_id",
    "f_mang",
    "f_khoahoc",
    "f_hddt",
    "f_mahedt",
    "cdr_plo_id",
    "cdr_dien_giai_plo_nd",
    "cdr_dien_giai_plo_nd_vn",
    "cdr_khung_plo_trong_so",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'cdr_khung') }}
