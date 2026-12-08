import logging
from contextlib import closing
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query
from trino.dbapi import connect
from trino.exceptions import Error

from api.dependencies import get_current_user
from api.routes.pipeline_preview import TRINO_CATALOG, TRINO_HOST, TRINO_PORT, TRINO_USER
from student_report import REPORT_PATH, export_report

router = APIRouter()
logger = logging.getLogger(__name__)


def fetch_gold(sql, values):
    with closing(connect(
        host=TRINO_HOST, port=TRINO_PORT, user=TRINO_USER,
        catalog=TRINO_CATALOG, request_timeout=30,
    )) as connection, closing(connection.cursor()) as cursor:
        cursor.execute(sql, values)
        return cursor.fetchall()


@router.get(REPORT_PATH, dependencies=[Depends(get_current_user)])
def download_student_report(
    ma_nganh: Annotated[str, Query(max_length=100)] = "",
    ma_khoa: Annotated[str, Query(max_length=100)] = "",
):
    try:
        return export_report(fetch_gold, ma_nganh, ma_khoa)
    except (Error, OSError) as exc:
        logger.warning("Gold student report query failed (%s)", type(exc).__name__)
        raise HTTPException(
            503, "Chưa đọc được bảng báo cáo Gold. Kiểm tra trạng thái publish và kết nối Trino."
        ) from exc
