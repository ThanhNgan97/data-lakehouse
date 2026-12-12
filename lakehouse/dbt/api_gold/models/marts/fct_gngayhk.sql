{{ config(alias=var('gngayhk_alias', 'gngayhk')) }}

select
    "f_namhoc",
    "f_ngaydau",
    "tuandau1",
    "tuandau2",
    "tuandau3",
    "sotuanhk1",
    "sotuanhk2",
    "sotuanhk3",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'gngayhk') }}
