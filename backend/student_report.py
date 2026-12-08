"""Shared query and workbook contract for the student composition demo."""

from io import BytesIO
from time import perf_counter

import xlsxwriter
from fastapi import Response


REPORT_PATH = "/reports/student-composition.xlsx"
FILENAME = "co-cau-sinh-vien.xlsx"
MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
HEADERS = (
    "Mã ngành", "Mã khóa", "Tên ngành", "Số bản ghi",
    "Số mã sinh viên khác nhau", "Số bản ghi chưa khớp danh mục",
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


def report_query(ma_nganh, ma_khoa, *, postgres=False):
    placeholder = "%s" if postgres else "?"
    prefix = "s." if postgres else ""
    predicates, values = [], []
    for column, raw in (("ma_nganh", ma_nganh), ("ma_khoa", ma_khoa)):
        if raw and raw.strip():
            predicates.append(f"{prefix}{column} = {placeholder}")
            values.append(raw.strip())
    filters = "where " + " and ".join(predicates) if predicates else ""
    template = POSTGRES_REPORT if postgres else GOLD_REPORT
    return template.format(filters=filters), values


def make_workbook(rows):
    # Use the same sort regardless of database collation.
    rows = sorted(rows, key=lambda row: (row[0] is None, row[0] or "",
                                         row[1] is None, row[1] or "", row[2]))
    stream = BytesIO()
    with xlsxwriter.Workbook(stream, {
        "in_memory": True, "strings_to_formulas": False, "strings_to_urls": False,
    }) as workbook:
        sheet = workbook.add_worksheet("Cơ cấu sinh viên")
        title = workbook.add_format({"bold": True, "font_size": 14})
        header = workbook.add_format({"bold": True, "bg_color": "#E8EEF7"})
        counts = workbook.add_format({"num_format": "#,##0"})
        sheet.merge_range("A1:F1", "Cơ cấu sinh viên theo ngành và khóa", title)
        sheet.write_row(2, 0, HEADERS, header)
        sheet.set_column("A:B", 16)
        sheet.set_column("C:C", 40)
        sheet.set_column("D:F", 32, counts)
        sheet.freeze_panes(3, 0)
        sheet.autofilter(2, 0, 2 + len(rows), len(HEADERS) - 1)
        for index, row in enumerate(rows, start=3):
            sheet.write_row(index, 0, row)
    return stream.getvalue()


def export_report(fetch_rows, ma_nganh, ma_khoa, *, postgres=False):
    started = perf_counter()
    sql, values = report_query(ma_nganh, ma_khoa, postgres=postgres)
    rows = fetch_rows(sql, values)
    fetched = perf_counter()
    contents = make_workbook(rows)
    finished = perf_counter()
    timings = {
        "query": 1000 * (fetched - started),
        "excel": 1000 * (finished - fetched),
        "total": 1000 * (finished - started),
    }
    return Response(contents, media_type=MEDIA_TYPE, headers={
        "Content-Disposition": f'attachment; filename="{FILENAME}"',
        "Cache-Control": "no-store",
        "Server-Timing": ", ".join(f"{name};dur={ms:.2f}" for name, ms in timings.items()),
    })
