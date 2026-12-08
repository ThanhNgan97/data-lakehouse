{{ config(alias=var('cdr_dtb_plo_tonghop_alias', 'cdr_dtb_plo_tonghop')) }}

select
    "f_masv",
    "cdr_plo_id",
    "cdr_dtb_plo_diem",
    "f_mhdiem",
    "f_nam_hoc",
    "f_hoc_ky",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'cdr_dtb_plo_tonghop') }}
