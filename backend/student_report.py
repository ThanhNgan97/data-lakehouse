"""Shared query and workbook contract for the student composition demo."""

from decimal import Decimal, ROUND_HALF_UP
from io import BytesIO
from time import perf_counter

import xlsxwriter
from fastapi import Response


REPORT_PATH = "/reports/student-composition.xlsx"
COURSE_REPORT_PATH = "/reports/course-results.xlsx"
FILENAME = "co-cau-sinh-vien.xlsx"
COURSE_FILENAME = "ket-qua-hoc-phan.xlsx"
MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
HEADERS = (
    "Mã ngành", "Mã khóa", "Tên ngành", "Số bản ghi",
    "Số mã sinh viên khác nhau", "Số bản ghi chưa khớp danh mục",
)
COURSE_HEADERS = (
    "Năm học", "Học kỳ", "Mã học phần", "Tên học phần", "Số bản ghi điểm",
    "Số điểm hợp lệ", "Số điểm thiếu hoặc không hợp lệ",
    "Số mã sinh viên khác nhau", "Tổng điểm (thang 4)", "Điểm trung bình (thang 4)",
)
POSTGRES_REPORT = """
with students as (
    select nullif(trim("F_MANG"), '') as ma_nganh,
           nullif(trim("F_MAKH"), '') as ma_khoa,
           nullif(trim("F_MASV"), '') as ma_sinh_vien
    from public."STDSV"
),
majors as (
    select nullif(trim("F_MANG"), '') as ma_nganh,
           nullif(trim("F_MAKH"), '') as ma_khoa,
           nullif(trim("F_TENNGVN"), '') as ten_nganh
    from public."CTDNG"
)
select s.ma_nganh, s.ma_khoa,
       case when d.ma_nganh is null then 'Chưa khớp danh mục'
            else coalesce(d.ten_nganh, 'Chưa có tên ngành') end as ten_nganh,
       count(*) as so_ban_ghi,
       count(distinct s.ma_sinh_vien) as so_ma_sinh_vien,
       count(*) - count(d.ma_nganh) as so_dong_chua_khop
from students s
left join majors d on s.ma_nganh = d.ma_nganh and s.ma_khoa = d.ma_khoa
{filters}
group by 1, 2, 3
"""
GOLD_REPORT = """
select ma_nganh, ma_khoa, ten_nganh, so_ban_ghi, so_ma_sinh_vien, so_dong_chua_khop
from lakehouse.gold.stdsv_co_cau_sinh_vien
{filters}
order by ma_nganh nulls last, ma_khoa nulls last
"""
POSTGRES_COURSE_REPORT = """
with grades as (
    select nullif(trim("F_NAM_HOC"), '') as nam_hoc,
           nullif(trim("F_HOC_KY"), '') as hoc_ky,
           nullif(trim("F_MAMH"), '') as ma_hoc_phan,
           nullif(trim("F_MASV"), '') as ma_sinh_vien,
           regexp_replace(replace(trim("F_DIEM4"), ',', '.'), '^0+(?=[0-9])', '') as diem
    from public."DIEMNOHP_TONGHOP"
),
courses as (
    select nullif(trim("F_MAMH"), '') as ma_hoc_phan,
           case when count(distinct nullif(trim("F_TENMHVN"), '')) > 1
                then 'Tên học phần không nhất quán'
                else coalesce(min(nullif(trim("F_TENMHVN"), '')), 'Chưa có tên học phần') end as ten_hoc_phan
    from public."CTDMH"
    where nullif(trim("F_MAMH"), '') is not null
    group by 1
),
scored as (
    select *, case when regexp_like(diem, '^([0-3]([.][0-9]*)?|[.][0-9]+|4([.]0*)?)$')
                   then cast(diem as decimal(20, 18)) end as diem_hop_le
    from grades
    {filters}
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
"""
GOLD_COURSE_REPORT = """
select nam_hoc, hoc_ky, ma_hoc_phan, ten_hoc_phan, so_ban_ghi, so_diem_hop_le,
       so_diem_khong_hop_le, so_ma_sinh_vien, tong_diem, diem_trung_binh
from lakehouse.gold.diemnohp_ket_qua_hoc_phan
{filters}
order by nam_hoc nulls last, hoc_ky nulls last, ma_hoc_phan nulls last
"""


def report_query(ma_nganh, ma_khoa, *, postgres=False):
    template = POSTGRES_REPORT if postgres else GOLD_REPORT
    prefix = "s." if postgres else ""
    return _filtered_query(template, (("ma_nganh", ma_nganh), ("ma_khoa", ma_khoa)), postgres, prefix)


def course_report_query(nam_hoc, hoc_ky, ma_hoc_phan, *, postgres=False):
    template = POSTGRES_COURSE_REPORT if postgres else GOLD_COURSE_REPORT
    return _filtered_query(template, (("nam_hoc", nam_hoc), ("hoc_ky", hoc_ky),
                                      ("ma_hoc_phan", ma_hoc_phan)), postgres)


def _filtered_query(template, fields, postgres, prefix=""):
    placeholder = "%s" if postgres else "?"
    predicates, values = [], []
    for column, raw in fields:
        if raw and raw.strip():
            predicates.append(f"{prefix}{column} = {placeholder}")
            values.append(raw.strip())
    filters = "where " + " and ".join(predicates) if predicates else ""
    return template.format(filters=filters), values


def make_workbook(rows, *, course_results=False):
    # Use the same sort regardless of database collation.
    sort_columns = 4 if course_results else 3
    rows = sorted(rows, key=lambda row: tuple((cell is None, cell or "") for cell in row[:sort_columns]))
    headers = COURSE_HEADERS if course_results else HEADERS
    stream = BytesIO()
    with xlsxwriter.Workbook(stream, {
        "in_memory": True, "strings_to_formulas": False, "strings_to_urls": False,
    }) as workbook:
        sheet = workbook.add_worksheet("Kết quả học phần" if course_results else "Cơ cấu sinh viên")
        title = workbook.add_format({"bold": True, "font_size": 14})
        header = workbook.add_format({"bold": True, "bg_color": "#E8EEF7"})
        counts = workbook.add_format({"num_format": "#,##0"})
        heading = "Kết quả học phần theo năm học và học kỳ" if course_results else "Cơ cấu sinh viên theo ngành và khóa"
        sheet.merge_range(0, 0, 0, len(headers) - 1, heading, title)
        sheet.write_row(2, 0, headers, header)
        if course_results:
            sheet.set_column("A:C", 16)
            sheet.set_column("D:D", 40)
            sheet.set_column("E:H", 32, counts)
            sheet.set_column("I:I", 25, workbook.add_format({"num_format": "#,##0.00######"}))
            sheet.set_column("J:J", 30, workbook.add_format({"num_format": "0.00"}))
        else:
            sheet.set_column("A:B", 16)
            sheet.set_column("C:C", 40)
            sheet.set_column("D:F", 32, counts)
        sheet.freeze_panes(3, 0)
        sheet.autofilter(2, 0, 2 + len(rows), len(headers) - 1)
        for index, row in enumerate(rows, start=3):
            if course_results and row[-1] is not None:
                average = Decimal(str(row[-1])).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                row = (*row[:-1], average)
            sheet.write_row(index, 0, row)
    return stream.getvalue()


def export_report(fetch_rows, ma_nganh, ma_khoa, *, postgres=False):
    return _export(fetch_rows, report_query(ma_nganh, ma_khoa, postgres=postgres))


def export_course_report(fetch_rows, nam_hoc, hoc_ky, ma_hoc_phan, *, postgres=False):
    query = course_report_query(nam_hoc, hoc_ky, ma_hoc_phan, postgres=postgres)
    return _export(fetch_rows, query, course_results=True)


def _export(fetch_rows, query, *, course_results=False):
    started = perf_counter()
    rows = fetch_rows(*query)
    fetched = perf_counter()
    contents = make_workbook(rows, course_results=course_results)
    finished = perf_counter()
    timings = {
        "query": 1000 * (fetched - started),
        "excel": 1000 * (finished - fetched),
        "total": 1000 * (finished - started),
    }
    return Response(contents, media_type=MEDIA_TYPE, headers={
        "Content-Disposition": f'attachment; filename="{COURSE_FILENAME if course_results else FILENAME}"',
        "Cache-Control": "no-store",
        "Server-Timing": ", ".join(f"{name};dur={ms:.2f}" for name, ms in timings.items()),
    })
