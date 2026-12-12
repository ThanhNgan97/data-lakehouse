{{ config(alias=var('kdmdetaincq_tonghop_alias', 'kdmdetaincq_tonghop')) }}

select
    "f_madetai",
    "f_tendetai",
    "f_mamh",
    "f_manh",
    "f_sosv",
    "f_madonvilk",
    "f_namhoc",
    "f_hocky",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'kdmdetaincq_tonghop') }}
