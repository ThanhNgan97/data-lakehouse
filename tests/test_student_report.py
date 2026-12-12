import io
import re
import sqlite3
import sys
from pathlib import Path
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

from student_report import course_report_query, export_course_report, export_report, report_query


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


def test_course_report_aggregates_and_export_match():
    dbt = ROOT / "lakehouse/dbt/api_gold"
    grade_sql = (dbt / "macros/course_grade.sql").read_text(encoding="utf-8").splitlines()[1:-1]
    parsed_grade = "\n".join(grade_sql).replace("{{ value }}", "diem")

    def compile_sql(path):
        return (dbt / path).read_text(encoding="utf-8").split("\n", 1)[1].replace(
            "{{ ref('fct_diemnohp_tonghop') }}", "public.DIEMNOHP_TONGHOP"
        ).replace("{{ source('published_gold', 'ctdmh') }}", "public.CTDMH").replace(
            "{{ course_grade('diem') }}", parsed_grade
        ).replace("{{ ref('agg_diemnohp_ket_qua_hoc_phan') }}", "main.course_output")

    with sqlite3.connect(":memory:") as database:
        database.create_function("regexp_like", 2, lambda value, pattern: bool(value and re.search(pattern, value)))
        database.create_function("regexp_replace", 3, lambda value, pattern, repl: (
            None if value is None else re.sub(pattern, repl, value)
        ))
        database.executescript("""
            attach database ':memory:' as public;
            create table public.DIEMNOHP_TONGHOP (
                F_NAM_HOC text, F_HOC_KY text, F_MAMH text, F_MASV text, F_DIEM4 text
            );
            create table public.CTDMH (F_MAMH text, F_TENMHVN text);
            insert into public.DIEMNOHP_TONGHOP values
                ('2026', '1', 'HP1', 'SV1', ' 02,5 '), ('2026', '1', 'HP1', 'SV1', '4'),
                ('2026', '1', 'HP1', 'SV2', '4,0'), ('2026', '1', 'HP1', '', ''),
                ('2026', '1', 'HP1', 'SV3', '4,001'), ('2026', '1', 'HP1', 'SV4', 'bad'),
                ('2026', '2', 'HP2', 'SV1', null), ('2026', '1', 'HP3', 'SV2', '.5'),
                ('2026', '1', null, 'SV5', '0');
            insert into public.CTDMH values
                ('HP1', 'Môn A'), (' HP1 ', 'Môn A'), ('HP1', 'Môn B'), ('HP2', '');
        """)
        database.execute("create table course_output as " + compile_sql("models/marts/agg_diemnohp_ket_qua_hoc_phan.sql"))

        def postgres(sql, values):
            return database.execute(sql.replace("%s", "?"), values).fetchall()

        def gold(sql, values):
            return database.execute(sql.replace("lakehouse.gold.diemnohp_ket_qua_hoc_phan", "course_output"), values).fetchall()

        rows = gold(*course_report_query("2026", "1", "HP1"))
        assert rows == [("2026", "1", "HP1", "Tên học phần không nhất quán", 6, 3, 3, 4, 10.5, 3.5)]
        assert gold(*course_report_query("2026", "2", "HP2")) == [
            ("2026", "2", "HP2", "Chưa có tên học phần", 1, 0, 1, 1, None, None)
        ]
        assert gold(*course_report_query("", "", "HP3"))[0][3] == "Chưa khớp danh mục"
        for filters in (("", "", ""), ("2026", "1", "HP1"), ("", "", "' OR 1=1 --")):
            baseline = export_course_report(postgres, *filters, postgres=True)
            lakehouse = export_course_report(gold, *filters)
            assert "ket-qua-hoc-phan.xlsx" in lakehouse.headers["content-disposition"]
            with ZipFile(io.BytesIO(baseline.body)) as left, ZipFile(io.BytesIO(lakehouse.body)) as right:
                for name in ("xl/worksheets/sheet1.xml", "xl/sharedStrings.xml"):
                    assert left.read(name) == right.read(name)

        checks = compile_sql("tests/diemnohp_report_reconciliation.sql")
        assert database.execute(checks).fetchall() == []
        database.execute("update course_output set tong_diem = 0 where ma_hoc_phan = 'HP1'")
        assert ("Report differs from grade detail",) in database.execute(checks).fetchall()
