{{ config(alias=var('cthdthn_alias', 'cthdthn')) }}

select
    "f_khoi",
    "f_nam",
    "f_hk",
    "f_stt",
    "f_mamh",
    "f_mhbb",
    "f_mhcg",
    "f_mhtc",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'cthdthn') }}
