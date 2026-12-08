{{ config(alias=var('diem_i_tonghop_alias', 'diem_i_tonghop')) }}

select
    "f_masv",
    "f_mamh",
    "f_manh",
    "f_nam_hoc",
    "f_hoc_ky",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'diem_i_tonghop') }}
