with ordered as (
    select *,
        try_cast(regexp_extract(quy_danh_gia, '^Q([1-4])/', 1) as integer) as quarter_number,
        try_cast(regexp_extract(quy_danh_gia, '/([0-9]{4})$', 1) as integer) as year_number
    from {{ ref('kpi_so_sanh_ky') }}
), weighted as (
    select ma_chi_tieu, tang_truong_phan_tram,
        row_number() over (partition by ma_chi_tieu order by year_number, quarter_number) as weight
    from ordered
    where tang_truong_phan_tram is not null
), growth as (
    select ma_chi_tieu,
        sum(tang_truong_phan_tram * weight) / sum(weight) as avg_growth_pct
    from weighted group by ma_chi_tieu
), latest as (
    select *, row_number() over (
        partition by ma_chi_tieu order by year_number desc, quarter_number desc) as recency
    from ordered
)
select l.ma_chi_tieu, l.nhom_don_vi, l.ten_phong_ban,
    l.quy_danh_gia as quy_hien_tai, l.muc_dat_numeric as muc_dat_hien_tai,
    'Q' || cast(case when quarter_number = 4 then 1 else quarter_number + 1 end as varchar)
        || '/' || cast(year_number + case when quarter_number = 4 then 1 else 0 end as varchar) as quy_du_doan,
    coalesce(g.avg_growth_pct, cast(0 as double)) as avg_growth_pct
from latest l left join growth g on l.ma_chi_tieu = g.ma_chi_tieu
where l.recency = 1
