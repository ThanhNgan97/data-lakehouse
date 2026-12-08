{{ config(enabled=var('stdsv_report_alias', '') != '') }}

with majors as (
    select nullif(trim(f_mang), '') as ma_nganh,
           nullif(trim(f_makh), '') as ma_khoa,
           nullif(trim(f_tenngvn), '') as ten_nganh
    from {{ source('published_gold', 'ctdng') }}
),
student_counts as (
    select nullif(trim(f_mang), '') as ma_nganh,
           nullif(trim(f_makh), '') as ma_khoa,
           count(*) as records,
           count(distinct nullif(trim(f_masv), '')) as students
    from {{ ref('fct_stdsv') }}
    group by 1, 2
),
report as (
    select * from {{ ref('agg_stdsv_co_cau_sinh_vien') }}
),
expected as (
    select s.ma_nganh, s.ma_khoa, s.records, s.students,
           case when d.ma_nganh is null then s.records else 0 end as unmatched,
           case when d.ma_nganh is null then 'Chưa khớp danh mục'
                else coalesce(d.ten_nganh, 'Chưa có tên ngành') end as ten_nganh
    from student_counts s
    left join majors d on s.ma_nganh = d.ma_nganh and s.ma_khoa = d.ma_khoa
)
select 'Duplicate normalized CTDNG key' as violation
from majors
where ma_nganh is not null and ma_khoa is not null
group by ma_nganh, ma_khoa
having count(*) > 1
union all
select 'Duplicate report grain'
from report
group by ma_nganh, ma_khoa
having count(*) > 1
union all
select 'Report differs from student detail or major catalog'
from expected e
full outer join report r
    on e.ma_nganh is not distinct from r.ma_nganh
    and e.ma_khoa is not distinct from r.ma_khoa
where e.records is distinct from r.so_ban_ghi
   or e.students is distinct from r.so_ma_sinh_vien
   or e.unmatched is distinct from r.so_dong_chua_khop
   or e.ten_nganh is distinct from r.ten_nganh
