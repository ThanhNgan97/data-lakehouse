{{ config(alias=var('dgrl_ket_qua_danh_gia_tonghop_alias', 'dgrl_ket_qua_danh_gia_tonghop')) }}

select
    "dgrl_ket_qua_danh_gia_id",
    "f_masv",
    "dgrl_phieu_danh_gia_id",
    "dgrl_tu_dien_tieu_chi_id",
    "dgrl_ket_qua_dg_diem_sv",
    "dgrl_ket_qua_dg_file_minh_chu",
    "dgrl_ket_qua_dg_diem_lop",
    "dgrl_ket_qua_dg_diem_dv",
    "dgrl_ket_qua_dg_diem_truong",
    "dgrl_ket_qua_dg_diem_tong_hop",
    "dgrl_ket_qua_dg_file_type",
    "dgrl_ket_qua_dg_file_size",
    "dgrl_ket_qua_dg_diem_dat",
    "dgrl_ket_qua_dg_ghi_chu",
    "dgrl_ket_qua_dg_file_ext",
    "dgrl_ket_qua_diem_sv_tmp",
    "dgrl_ket_qua_diem_lop_tmp",
    "dgrl_ket_qua_diem_th_tmp",
    "f_nam_hoc",
    "f_hoc_ky",
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'dgrl_ket_qua_danh_gia_tonghop') }}
