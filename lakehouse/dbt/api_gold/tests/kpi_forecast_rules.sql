with history as (
    select *, try_cast(substr(quy_danh_gia, 4) as integer)*4
        + try_cast(substr(quy_danh_gia, 2, 1) as integer) as period_number
    from {{ ref('kpi_so_sanh_ky') }}
), weights as (
    select a.ma_chi_tieu, a.period_number, a.tang_truong_phan_tram, count(*) as weight
    from history a join history b on a.ma_chi_tieu = b.ma_chi_tieu and b.period_number <= a.period_number
    where a.tang_truong_phan_tram is not null and b.tang_truong_phan_tram is not null
    group by a.ma_chi_tieu, a.period_number, a.tang_truong_phan_tram
), growth as (
    select ma_chi_tieu, sum(tang_truong_phan_tram*weight)/sum(weight) as wma
    from weights group by ma_chi_tieu
), latest as (
    select h.* from history h where not exists (
        select 1 from history b where b.ma_chi_tieu = h.ma_chi_tieu and b.period_number > h.period_number)
), expected as (
    select h.*, coalesce(g.wma, cast(0 as double)) as wma
    from latest h left join growth g on h.ma_chi_tieu = g.ma_chi_tieu
)
select coalesce(e.ma_chi_tieu, f.ma_chi_tieu) as ma_chi_tieu
from expected e full outer join {{ ref('kpi_du_doan_tuong_lai') }} f on e.ma_chi_tieu = f.ma_chi_tieu
where e.ma_chi_tieu is null or f.ma_chi_tieu is null
   or f.nhom_don_vi is distinct from e.nhom_don_vi or f.ten_phong_ban is distinct from e.ten_phong_ban
   or f.quy_hien_tai is distinct from e.quy_danh_gia
   or f.muc_dat_hien_tai is distinct from e.muc_dat_numeric
   or f.avg_growth_pct is null or not is_finite(f.avg_growth_pct) or abs(f.avg_growth_pct-e.wma)>1e-9
   or f.muc_dat_du_doan is distinct from round(e.muc_dat_numeric*(1+e.wma/100),2)
   or f.quy_du_doan is distinct from ('Q' || cast(mod(e.period_number,4)+1 as varchar)
       || '/' || cast(cast(floor(cast(e.period_number as double)/4) as integer) as varchar))
   or f.thoi_gian_du_doan is null
union all
select ma_chi_tieu from {{ ref('kpi_du_doan_tuong_lai') }} group by ma_chi_tieu having count(*) <> 1
