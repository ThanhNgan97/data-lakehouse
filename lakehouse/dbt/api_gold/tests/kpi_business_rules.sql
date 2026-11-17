with ranked as (
    select *, percent_rank() over (order by ty_le_hoan_thanh_phan_tram desc) as p
    from {{ ref('kpi_tong_hop_don_vi') }}
)
select 'summary' as rule from ranked
where ty_le_hoan_thanh_phan_tram is null or ty_le_hoan_thanh_phan_tram not between 0 and 100
   or risk_score is null or sum_muc_dat_numeric is null or avg_muc_dat_numeric is null
   or abs(ty_le_hoan_thanh_phan_tram - round(cast(so_chi_tieu_dat as double) / tong_chi_tieu_danh_gia * 100, 2)) > 1e-9
   or total_records <> tong_chi_tieu_danh_gia or target_value <> 100
   or target_achievement_pct is distinct from ty_le_hoan_thanh_phan_tram
   or target_variance_amount is distinct from round(ty_le_hoan_thanh_phan_tram - 100, 2)
   or performance_tier is distinct from (case when p <= .2 or target_achievement_pct >= 90 then 'TIER_A'
        when p <= .5 or target_achievement_pct >= 75 then 'TIER_B' else 'TIER_C' end)
   or health_status is distinct from (case when target_achievement_pct >= 85 then 'HEALTHY'
        when target_achievement_pct >= 60 then 'AT_RISK' else 'CRITICAL' end)
   or action_priority is distinct from (case health_status when 'CRITICAL' then 'HIGH' when 'AT_RISK' then 'MEDIUM' else 'LOW' end)
   or abs(risk_score - round(case health_status when 'CRITICAL' then .70 + .30*p when 'AT_RISK' then .40+.25*p else .05+.15*p end,2)) > 1e-9
   or alert_flag is distinct from (health_status <> 'HEALTHY') or aging_days <> 0
union all
select 'comparison' from {{ ref('kpi_so_sanh_ky') }}
where tang_truong_phan_tram is distinct from (case when muc_dat_numeric_ky_truoc is not null and muc_dat_numeric_ky_truoc <> 0
    then round((muc_dat_numeric - muc_dat_numeric_ky_truoc) / muc_dat_numeric_ky_truoc * 100, 2) else cast(null as double) end)
