{{ config(alias=var('dtdquydoi_alias', 'dtdquydoi')) }}

select
    "f_diem10l",
    "f_diem10h",
    "f_diem4",
    "f_diemchu",
    "f_ghichu",
    "f_id",
    "f_user",
    "f_hddt",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'dtdquydoi') }}
