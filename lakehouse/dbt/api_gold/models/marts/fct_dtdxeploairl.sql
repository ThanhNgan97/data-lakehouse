{{ config(alias=var('dtdxeploairl_alias', 'dtdxeploairl')) }}

select
    "f_diengiai",
    "f_diemmin",
    "f_diemmax",
    "f_diengiai_tcvn3",
    "f_diengiai_en",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'dtdxeploairl') }}
