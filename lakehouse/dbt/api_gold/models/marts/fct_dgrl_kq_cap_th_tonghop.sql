{{ config(alias=var('dgrl_kq_cap_th_tonghop_alias', 'dgrl_kq_cap_th_tonghop')) }}

select
    "f_masv",
    "dgrl_phieu_danh_gia_id",
    "dgrl_tu_dien_tieu_chi_id",
    "dgrl_kq_cap_th_he_thong",
    "dgrl_kq_cap_th_sv",
    "dgrl_kq_cap_th_lop",
    "dgrl_kq_cap_th_dat",
    "f_nam_hoc",
    "f_hoc_ky",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'dgrl_kq_cap_th_tonghop') }}
