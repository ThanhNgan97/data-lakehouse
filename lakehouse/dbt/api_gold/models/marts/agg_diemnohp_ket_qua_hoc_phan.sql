{{ config(alias=var('diemnohp_report_alias', 'diemnohp_ket_qua_hoc_phan')) }}

with grades as (
    select nullif(trim(f_nam_hoc), '') as nam_hoc,
           nullif(trim(f_hoc_ky), '') as hoc_ky,
           nullif(trim(f_mamh), '') as ma_hoc_phan,
           nullif(trim(f_masv), '') as ma_sinh_vien,
           regexp_replace(replace(trim(f_diem4), ',', '.'), '^0+(?=[0-9])', '') as diem
    from {{ ref('fct_diemnohp_tonghop') }}
),
courses as (
    select nullif(trim(f_mamh), '') as ma_hoc_phan,
           case when count(distinct nullif(trim(f_tenmhvn), '')) > 1
                then 'Tên học phần không nhất quán'
                else coalesce(min(nullif(trim(f_tenmhvn), '')), 'Chưa có tên học phần') end as ten_hoc_phan
    from {{ source('published_gold', 'ctdmh') }}
    where nullif(trim(f_mamh), '') is not null
    group by 1
),
scored as (
    select *, {{ course_grade('diem') }} as diem_hop_le from grades
)
select g.nam_hoc, g.hoc_ky, g.ma_hoc_phan,
       coalesce(c.ten_hoc_phan, 'Chưa khớp danh mục') as ten_hoc_phan,
       count(*) as so_ban_ghi,
       count(g.diem_hop_le) as so_diem_hop_le,
       count(*) - count(g.diem_hop_le) as so_diem_khong_hop_le,
       count(distinct g.ma_sinh_vien) as so_ma_sinh_vien,
       sum(g.diem_hop_le) as tong_diem,
       avg(g.diem_hop_le) as diem_trung_binh
from scored g
left join courses c on g.ma_hoc_phan = c.ma_hoc_phan
group by 1, 2, 3, 4
