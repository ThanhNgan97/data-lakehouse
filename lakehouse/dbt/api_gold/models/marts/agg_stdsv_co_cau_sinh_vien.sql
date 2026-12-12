{{ config(alias=var('stdsv_report_alias', 'stdsv_co_cau_sinh_vien')) }}

with students as (
    select nullif(trim(f_mang), '') as ma_nganh,
           nullif(trim(f_makh), '') as ma_khoa,
           nullif(trim(f_masv), '') as ma_sinh_vien
    from {{ ref('fct_stdsv') }}
),
majors as (
    select nullif(trim(f_mang), '') as ma_nganh,
           nullif(trim(f_makh), '') as ma_khoa,
           nullif(trim(f_tenngvn), '') as ten_nganh
    from {{ source('published_gold', 'ctdng') }}
)
select s.ma_nganh, s.ma_khoa,
       case when d.ma_nganh is null then 'Chưa khớp danh mục'
            else coalesce(d.ten_nganh, 'Chưa có tên ngành') end as ten_nganh,
       count(*) as so_ban_ghi,
       count(distinct s.ma_sinh_vien) as so_ma_sinh_vien,
       count(*) - count(d.ma_nganh) as so_dong_chua_khop
from students s
left join majors d on s.ma_nganh = d.ma_nganh and s.ma_khoa = d.ma_khoa
group by 1, 2, 3
