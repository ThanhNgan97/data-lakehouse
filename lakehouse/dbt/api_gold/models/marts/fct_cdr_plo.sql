{{ config(alias=var('cdr_plo_alias', 'cdr_plo')) }}

select
    "cdr_plo_id",
    "cdr_plo_ma",
    "cdr_plo_ten",
    "cdr_plo_ten_vn",
    "cdr_plo_trang_thai",
    "cdr_plo_trong_so",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'cdr_plo') }}
