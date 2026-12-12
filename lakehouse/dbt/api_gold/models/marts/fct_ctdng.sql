{{ config(alias=var('ctdng_alias', 'ctdng')) }}

select
    "f_makh",
    "f_mang",
    "f_tenng",
    "f_tenngvn",
    "f_ptgiamhp",
    "f_mocgd",
    "f_ttng",
    "f_tenngeg",
    "f_danhhieu",
    "f_makng",
    "f_supham",
    "f_mabm",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'ctdng') }}
