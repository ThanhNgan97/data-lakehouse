{{ config(tags=['kpi'], alias=var('kpi_aliases', {}).get('kpi_tong_hop_don_vi', 'kpi_tong_hop_don_vi')) }}
with classified as (
    select *,
        case when ty_le_hoan_thanh_phan_tram >= 85 then 'HEALTHY'
             when ty_le_hoan_thanh_phan_tram >= 60 then 'AT_RISK' else 'CRITICAL' end as health_status
    from {{ ref('int_kpi_summary_metrics') }}
)
select quy_danh_gia, nhom_don_vi,
    tong_chi_tieu_danh_gia, so_chi_tieu_dat, so_chi_tieu_khong_dat,
    ty_le_hoan_thanh_phan_tram,
    cast(current_timestamp as timestamp(6) with time zone) as thoi_gian_dong_goi_gold,
    total_records, sum_muc_dat_numeric, avg_muc_dat_numeric,
    cast(current_timestamp as timestamp(6) with time zone) as thoi_gian_cap_nhat,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_generated_at,
    cast(100 as double) as target_value,
    ty_le_hoan_thanh_phan_tram as target_achievement_pct,
    round(ty_le_hoan_thanh_phan_tram - 100, 2) as target_variance_amount,
    case when p_rank <= 0.20 or ty_le_hoan_thanh_phan_tram >= 90 then 'TIER_A'
         when p_rank <= 0.50 or ty_le_hoan_thanh_phan_tram >= 75 then 'TIER_B' else 'TIER_C' end as performance_tier,
    health_status,
    case health_status when 'CRITICAL' then 'HIGH' when 'AT_RISK' then 'MEDIUM' else 'LOW' end as action_priority,
    round(case health_status when 'CRITICAL' then 0.70 + 0.30 * p_rank
          when 'AT_RISK' then 0.40 + 0.25 * p_rank else 0.05 + 0.15 * p_rank end, 2) as risk_score,
    health_status <> 'HEALTHY' as alert_flag,
    cast(0 as integer) as aging_days,
    case health_status
        when 'CRITICAL' then 'Cần can thiệp khẩn / Rà soát nguyên nhân không đạt chỉ tiêu'
        when 'AT_RISK' then 'Đôn đốc tiến độ / Cảnh báo nguy cơ chậm trễ'
        else 'Duy trì hiệu suất / Đề xuất vinh danh khen thưởng' end as recommended_action
from classified
