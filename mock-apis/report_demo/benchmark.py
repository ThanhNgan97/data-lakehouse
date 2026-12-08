"""Compare the two XLSX exports against the same filters and snapshot."""

import argparse
from getpass import getpass
from io import BytesIO
import json
from pathlib import Path
import re
from statistics import median
from tempfile import mkdtemp
from time import perf_counter
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from xml.etree import ElementTree
from zipfile import ZipFile


def download(endpoint, filters, token=None):
    url = endpoint + "?" + urlencode(filters)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    started = perf_counter()
    with urlopen(Request(url, headers=headers), timeout=150) as response:
        workbook = response.read()
        elapsed = (perf_counter() - started) * 1000
        timings = dict(re.findall(r"(query|excel|total);dur=([\d.]+)", response.headers["Server-Timing"]))
    with ZipFile(BytesIO(workbook)) as archive:
        cells = tuple(archive.read(name) for name in (
            "xl/worksheets/sheet1.xml", "xl/sharedStrings.xml",
        ))
    return workbook, cells, [float(timings[key]) for key in ("query", "excel", "total")] + [elapsed]


def data_row_count(worksheet):
    root = ElementTree.fromstring(worksheet)
    return sum(int(row.attrib["r"]) >= 4 for row in root.findall("./{*}sheetData/{*}row"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres", default="http://127.0.0.1:8092")
    parser.add_argument("--lakehouse", default="http://127.0.0.1:8001")
    parser.add_argument("--report", choices=("course-results", "student-composition"), default="course-results")
    parser.add_argument("--save-dir", type=Path, help="Lưu cặp Excel cuối vào một thư mục con mới.")
    parser.add_argument("--nam-hoc")
    parser.add_argument("--hoc-ky")
    parser.add_argument("--ma-hoc-phan")
    parser.add_argument("--ma-nganh")
    parser.add_argument("--ma-khoa")
    args = parser.parse_args()
    valid_fields = {
        "course-results": ("nam_hoc", "hoc_ky", "ma_hoc_phan"),
        "student-composition": ("ma_nganh", "ma_khoa"),
    }[args.report]
    filter_names = ("nam_hoc", "hoc_ky", "ma_hoc_phan", "ma_nganh", "ma_khoa")
    filters = {key: getattr(args, key) for key in filter_names if getattr(args, key)}
    if filters.keys() - set(valid_fields):
        parser.error("Bộ lọc không thuộc loại báo cáo đã chọn.")
    api = args.lakehouse.rstrip("/") + "/api"
    credentials = urlencode({
        "username": input("Tài khoản Lakehouse: "),
        "password": getpass("Mật khẩu Lakehouse: "),
    }).encode()
    with urlopen(Request(api + "/login", data=credentials), timeout=15) as response:
        token = json.load(response)["access_token"]

    path = f"/reports/{args.report}.xlsx"
    samples = {"PostgreSQL": [], "Lakehouse": []}
    print("Lượt  Luồng        Truy vấn    Excel    Server    Nhận file (ms)")
    for attempt in range(1, 6):
        pg_workbook, pg_cells, pg = download(args.postgres.rstrip("/") + path, filters)
        gold_workbook, gold_cells, gold = download(api + path, filters, token)
        if pg_cells != gold_cells:
            raise SystemExit(f"Hai workbook khác nội dung ở lượt {attempt}. Kiểm tra snapshot và bộ lọc.")
        row_count = data_row_count(pg_cells[0])
        if row_count == 0:
            raise SystemExit(f"Hai file chỉ có tiêu đề ở lượt {attempt}. Kiểm tra bộ lọc và dữ liệu nguồn.")
        for name, row in (("PostgreSQL", pg), ("Lakehouse", gold)):
            samples[name].append(row)
            print(f"{attempt:>4}  {name:<12}" + "".join(f"{value:>10.2f}" for value in row), flush=True)

    pg, gold = (median(row[-1] for row in samples[name]) for name in samples)
    for name, rows in samples.items():
        print(f"Trung vị {name:<12}" + "".join(f"{median(values):>10.2f}" for values in zip(*rows)))
    print(f"Tỷ lệ trung vị nhận file PostgreSQL/Lakehouse: {pg / gold:.2f}×")
    print(f"Số dòng dữ liệu trong mỗi file Excel ở lượt cuối: {row_count}")
    if args.save_dir:
        args.save_dir.mkdir(parents=True, exist_ok=True)
        directory = Path(mkdtemp(prefix=args.report + "-", dir=args.save_dir))
        for name, workbook in (("postgres.xlsx", pg_workbook), ("lakehouse.xlsx", gold_workbook)):
            (directory / name).write_bytes(workbook)
        print(f"Đã lưu hai file Excel tại {directory.resolve()}")


if __name__ == "__main__":
    main()
