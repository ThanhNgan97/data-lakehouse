{{ config(alias=var('ctdhedt_alias', 'ctdhedt')) }}

select
    "f_mahedt",
    "f_tendt",
    "f_tendtvn",
    "f_sohkdt",
    "f_gcpl",
    "f_sohkmax",
    "f_tthedt",
    "f_tendteg",
    "f_hddt_hdt",
    "f_loaihinh",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'ctdhedt') }}
