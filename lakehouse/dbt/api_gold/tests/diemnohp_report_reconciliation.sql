{{ config(enabled=var('diemnohp_report_alias', '') != '') }}

with grades as (
    select nullif(trim(f_nam_hoc), '') as nam_hoc,
           nullif(trim(f_hoc_ky), '') as hoc_ky,
           nullif(trim(f_mamh), '') as ma_hoc_phan,
           nullif(trim(f_masv), '') as ma_sinh_vien,
           regexp_replace(replace(trim(f_diem4), ',', '.'), '^0+(?=[0-9])', '') as diem
    from {{ ref('fct_diemnohp_tonghop') }}
),
expected as (
    select nam_hoc, hoc_ky, ma_hoc_phan, count(*) as so_ban_ghi,
           count({{ course_grade('diem') }}) as so_diem_hop_le,
           count(distinct ma_sinh_vien) as so_ma_sinh_vien,
           sum({{ course_grade('diem') }}) as tong_diem,
           avg({{ course_grade('diem') }}) as diem_trung_binh
    from grades
    group by 1, 2, 3
),
report as (
    select * from {{ ref('agg_diemnohp_ket_qua_hoc_phan') }}
)
select 'Duplicate report grain' as violation
from report
group by nam_hoc, hoc_ky, ma_hoc_phan
having count(*) > 1
union all
select 'Report differs from grade detail'
from expected e
full outer join report r
    on e.nam_hoc is not distinct from r.nam_hoc
    and e.hoc_ky is not distinct from r.hoc_ky
    and e.ma_hoc_phan is not distinct from r.ma_hoc_phan
where e.so_ban_ghi is distinct from r.so_ban_ghi
   or e.so_diem_hop_le is distinct from r.so_diem_hop_le
   or e.so_ban_ghi - e.so_diem_hop_le is distinct from r.so_diem_khong_hop_le
   or e.so_ma_sinh_vien is distinct from r.so_ma_sinh_vien
   or e.tong_diem is distinct from r.tong_diem
   or e.diem_trung_binh is distinct from r.diem_trung_binh
