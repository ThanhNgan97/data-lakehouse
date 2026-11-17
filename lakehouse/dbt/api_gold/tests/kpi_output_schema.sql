select 'kpi_tong_hop_don_vi' as model, column_name from (
{{ assert_output_schema(ref('kpi_tong_hop_don_vi'), [('quy_danh_gia', 'varchar'),
('nhom_don_vi', 'varchar'),
('tong_chi_tieu_danh_gia', 'bigint'),
('so_chi_tieu_dat', 'bigint'),
('so_chi_tieu_khong_dat', 'bigint'),
('ty_le_hoan_thanh_phan_tram', 'double'),
('thoi_gian_dong_goi_gold', 'timestamp(6) with time zone'),
('total_records', 'bigint'),
('sum_muc_dat_numeric', 'double'),
('avg_muc_dat_numeric', 'double'),
('thoi_gian_cap_nhat', 'timestamp(6) with time zone'),
('_gold_generated_at', 'timestamp(6) with time zone'),
('target_value', 'double'),
('target_achievement_pct', 'double'),
('target_variance_amount', 'double'),
('performance_tier', 'varchar'),
('health_status', 'varchar'),
('action_priority', 'varchar'),
('risk_score', 'double'),
('alert_flag', 'boolean'),
('aging_days', 'integer'),
('recommended_action', 'varchar')]) }}
)
union all
select 'kpi_chi_tiet_dashboard' as model, column_name from (
{{ assert_output_schema(ref('kpi_chi_tiet_dashboard'), [('ma_chi_tieu', 'varchar'),
('nhom_don_vi', 'varchar'),
('ten_phong_ban', 'varchar'),
('quy_danh_gia', 'varchar'),
('noi_dung_muc_tieu', 'varchar'),
('dinh_ky_thu_thap', 'varchar'),
('muc_dang_ky', 'varchar'),
('muc_dat', 'varchar'),
('muc_dat_numeric', 'double'),
('ket_qua_he_thong', 'varchar'),
('nguyen_nhan', 'varchar'),
('hanh_dong_khac_phuc', 'varchar'),
('file_nguon', 'varchar'),
('minh_chung_type', 'varchar'),
('minh_chung_path', 'varchar'),
('thoi_gian_dong_goi_gold', 'timestamp(6) with time zone')]) }}
)
union all
select 'kpi_so_sanh_ky' as model, column_name from (
{{ assert_output_schema(ref('kpi_so_sanh_ky'), [('ma_chi_tieu', 'varchar'),
('nhom_don_vi', 'varchar'),
('ten_phong_ban', 'varchar'),
('quy_danh_gia', 'varchar'),
('muc_dat_numeric', 'double'),
('quy_danh_gia_ky_truoc', 'varchar'),
('muc_dat_numeric_ky_truoc', 'double'),
('tang_truong_phan_tram', 'double'),
('thoi_gian_dong_goi_gold', 'timestamp(6) with time zone')]) }}
)
union all
select 'dm_chi_tieu' as model, column_name from (
{{ assert_output_schema(ref('dm_chi_tieu'), [('ma_chi_tieu', 'varchar'),
('nhom_don_vi', 'varchar'),
('ten_phong_ban', 'varchar'),
('noi_dung_muc_tieu', 'varchar'),
('ky_dau_tien_xuat_hien', 'varchar'),
('ky_gan_nhat_cap_nhat', 'varchar'),
('nguon_bang_chi_tiet', 'varchar'),
('nguon_bang_tong_hop', 'varchar'),
('nguon_bang_so_sanh_ky', 'varchar'),
('cot_khoa_join', 'varchar'),
('thoi_gian_dong_goi_gold', 'timestamp(6) with time zone')]) }}
)
