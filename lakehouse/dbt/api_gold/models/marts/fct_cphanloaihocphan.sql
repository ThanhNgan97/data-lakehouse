{{ config(alias=var('cphanloaihocphan_alias', 'cphanloaihocphan')) }}

select
    "f_id",
    "f_mamh",
    "f_hddt",
    "f_dcuong_chung",
    "f_dtra_ttclc",
    "f_tienganhtc",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'cphanloaihocphan') }}
