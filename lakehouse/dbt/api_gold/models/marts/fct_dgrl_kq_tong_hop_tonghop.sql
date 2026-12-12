{{ config(alias=var('dgrl_kq_tong_hop_tonghop_alias', 'dgrl_kq_tong_hop_tonghop')) }}

select
    "dgrl_kq_tong_hop_id",
    "f_masv",
    "dgrl_phieu_danh_gia_id",
    "dgrl_kq_tong_hop_diem_rl",
    "dgrl_ket_qua_dg_trang_thai",
    "dgrl_kq_tong_hop_diem_rl_sv",
    "dgrl_kq_tong_hop_diem_rl_ht",
    "dgrl_kq_tong_hop_cvht_cham",
    "dgrl_kq_tong_hop_sv_cham",
    "dgrl_kq_tong_hop_diem_rl_lp",
    "f_nam_hoc",
    "f_hoc_ky",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'dgrl_kq_tong_hop_tonghop') }}
