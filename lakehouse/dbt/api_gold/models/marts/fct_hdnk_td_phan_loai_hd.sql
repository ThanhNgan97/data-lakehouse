{{ config(alias=var('hdnk_td_phan_loai_hd_alias', 'hdnk_td_phan_loai_hd')) }}

select
    "hdnk_td_phan_loai_hd_id",
    "hdnk_td_phan_loai_hd_ma",
    "hdnk_td_phan_loai_hd_ten",
    "hdnk_td_phan_loai_hd_ten_vn",
    "hdnk_td_phan_loai_tc_phe_duyet",
    "hdnk_td_phan_loai_tg_dk_min",
    "hdnk_td_phan_loai_disable_xoa",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'hdnk_td_phan_loai_hd') }}
