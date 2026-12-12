{{ config(alias=var('ctdnhomng_alias', 'ctdnhomng')) }}

select
    "f_manhomng",
    "f_tennhomngvn",
    "f_tennhomngen",
    "f_makh",
    "f_tennhomng",
    "f_mang_bo",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'ctdnhomng') }}
