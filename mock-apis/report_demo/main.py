import logging
import os
from contextlib import closing
from pathlib import Path
from typing import Annotated

import psycopg2
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse

from student_report import COURSE_REPORT_PATH, REPORT_PATH, export_course_report, export_report

app = FastAPI(title="Demo báo cáo PostgreSQL")
logger = logging.getLogger(__name__)


def fetch_postgres(sql, values):
    dsn = os.getenv("DATABASE_URL")
    if not dsn:
        raise HTTPException(503, "Chưa cấu hình kết nối PostgreSQL.")
    with closing(psycopg2.connect(dsn, connect_timeout=5)) as connection:
        connection.set_session(readonly=True)
        with connection.cursor() as cursor:
            cursor.execute("SET LOCAL statement_timeout = '120s'")
            cursor.execute(sql, values)
            return cursor.fetchall()


@app.get("/")
def index():
    return FileResponse(Path(__file__).with_name("index.html"))


@app.get(REPORT_PATH)
def download_report(
    ma_nganh: Annotated[str, Query(max_length=100)] = "",
    ma_khoa: Annotated[str, Query(max_length=100)] = "",
):
    try:
        return export_report(fetch_postgres, ma_nganh, ma_khoa, postgres=True)
    except psycopg2.Error as exc:
        logger.warning("PostgreSQL student report failed (%s)", type(exc).__name__)
        raise HTTPException(503, "Không truy vấn được báo cáo PostgreSQL.") from exc


@app.get(COURSE_REPORT_PATH)
def download_course_report(
    nam_hoc: Annotated[str, Query(max_length=100)] = "",
    hoc_ky: Annotated[str, Query(max_length=100)] = "",
    ma_hoc_phan: Annotated[str, Query(max_length=100)] = "",
):
    try:
        return export_course_report(fetch_postgres, nam_hoc, hoc_ky, ma_hoc_phan, postgres=True)
    except psycopg2.Error as exc:
        logger.warning("PostgreSQL course report failed (%s)", type(exc).__name__)
        raise HTTPException(503, "Không truy vấn được báo cáo học phần PostgreSQL.") from exc
