{{ config(tags=['kpi'], alias=var('kpi_aliases', {}).get('kpi_du_doan_tuong_lai', 'kpi_du_doan_tuong_lai')) }}
select ma_chi_tieu, nhom_don_vi, ten_phong_ban, quy_hien_tai, muc_dat_hien_tai,
    quy_du_doan, round(muc_dat_hien_tai * (1 + avg_growth_pct / 100), 2) as muc_dat_du_doan,
    avg_growth_pct, cast(current_timestamp as timestamp(6) with time zone) as thoi_gian_du_doan
from {{ ref('int_kpi_forecast_wma') }}
