{{ config(alias=var('stdsv_alias', 'stdsv')) }}

select
    f_masv,
    f_nhhkv,
    f_nhhkv2,
    f_nhhkr,
    f_tenlop,
    f_mang,
    f_makh,
    f_hkv,
    f_nhv,
    f_ldr,
    f_hkr,
    f_nhr,
    f_hdien,
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'stdsv') }}
