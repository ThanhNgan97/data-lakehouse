import io
import sqlite3
import sys
from pathlib import Path
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

from student_report import export_report, report_query


def test_report_queries_and_workbook_match():
    with sqlite3.connect(":memory:") as database:
        database.executescript("""
            attach database ':memory:' as public;
            create table public.STDSV (F_MANG text, F_MAKH text, F_MASV text);
            create table public.CTDNG (F_MANG text, F_MAKH text, F_TENNGVN text);
            insert into public.STDSV values
                (' 001 ', 'K1', 'S01'), ('001', 'K1', 'S01'), ('001', 'K1', ''),
                ('002', 'K1', 'S02'), ('003', 'K1', 'S03'), (' ', 'K1', 'S04');
            insert into public.CTDNG values
                ('001', 'K1', '=1+2'), ('002', 'K1', ' ');
        """)
        marts = ROOT / "lakehouse/dbt/api_gold/models/marts"
        gold_sql = (marts / "agg_stdsv_co_cau_sinh_vien.sql").read_text(encoding="utf-8")
        gold_sql = gold_sql.split("\n", 1)[1].replace(
            "{{ ref('fct_stdsv') }}", "public.STDSV"
        ).replace("{{ source('published_gold', 'ctdng') }}", "public.CTDNG")
        database.execute("create table report as " + gold_sql)

        def postgres(sql, values):
            return database.execute(sql.replace("%s", "?"), values).fetchall()

        def gold(sql, values):
            return database.execute(sql.replace("lakehouse.gold.stdsv_co_cau_sinh_vien", "report"), values).fetchall()

        assert gold(*report_query("", "")) == [
            ("001", "K1", "=1+2", 3, 1, 0),
            ("002", "K1", "Chưa có tên ngành", 1, 1, 0),
            ("003", "K1", "Chưa khớp danh mục", 1, 1, 1),
            (None, "K1", "Chưa khớp danh mục", 1, 1, 1),
        ]
        for filters in (("", ""), (" 001 ", "K1"), ("' or 1=1 --", "")):
            pg = export_report(postgres, *filters, postgres=True)
            lakehouse = export_report(gold, *filters)
            assert all(key + ";dur=" in pg.headers["server-timing"] for key in ("query", "excel", "total"))
            with ZipFile(io.BytesIO(pg.body)) as left, ZipFile(io.BytesIO(lakehouse.body)) as right:
                for name in ("xl/worksheets/sheet1.xml", "xl/sharedStrings.xml"):
                    assert left.read(name) == right.read(name)
                assert b"<f>" not in left.read("xl/worksheets/sheet1.xml")

        checks = (ROOT / "lakehouse/dbt/api_gold/tests/stdsv_report_reconciliation.sql").read_text(encoding="utf-8")
        checks = checks.split("\n", 1)[1].replace(
            "{{ ref('fct_stdsv') }}", "public.STDSV"
        ).replace("{{ source('published_gold', 'ctdng') }}", "public.CTDNG").replace(
            "{{ ref('agg_stdsv_co_cau_sinh_vien') }}", "main.report"
        )
        assert not database.execute(checks).fetchall()
        database.execute("insert into public.CTDNG values ('001 ', 'K1', 'Duplicate')")
        assert ("Duplicate normalized CTDNG key",) in database.execute(checks).fetchall()
