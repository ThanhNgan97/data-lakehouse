{{ config(alias=var('dgrl_td_muc_xep_loai_tonghop_alias', 'dgrl_td_muc_xep_loai_tonghop')) }}

select
    "dgrl_td_muc_xep_loai_id",
    "dgrl_td_muc_xep_loai_ma",
    "dgrl_td_muc_xep_loai_ten",
    "dgrl_td_muc_xep_loai_ten_vn",
    "dgrl_td_muc_xep_loai_tu",
    "dgrl_td_muc_xep_loai_den",
    "dgrl_td_muc_xep_loai_dat",
    "f_nam_hoc",
    "f_hoc_ky",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'dgrl_td_muc_xep_loai_tonghop') }}
