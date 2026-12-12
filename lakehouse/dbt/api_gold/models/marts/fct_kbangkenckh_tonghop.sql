{{ config(alias=var('kbangkenckh_tonghop_alias', 'kbangkenckh_tonghop')) }}

select
    "f_manv",
    "f_iddmcv",
    "f_giochuan",
    "f_giothucte",
    "f_idvaitro",
    "f_madetai_decuong",
    "f_loai",
    "f_madot",
    "f_namhoc",
    "f_hocky",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'kbangkenckh_tonghop') }}
