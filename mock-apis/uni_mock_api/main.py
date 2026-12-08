import logging
import os
from datetime import datetime
from typing import Annotated

import psycopg
from fastapi import FastAPI, HTTPException, Query
from psycopg import sql

app = FastAPI(title="University Mock API", version="1.0.0")
logger = logging.getLogger(__name__)

TABLES = frozenset({
    "ADHOCPHANTUONGDUONG",
    "CDR_DTB_PLO_TONGHOP",
    "CDR_KHUNG",
    "CDR_PLO",
    "CKHOAHOC",
    "CPHANLOAIHOCPHAN",
    "CTDHEDT",
    "CTDKHOI",
    "CTDMH",
    "CTDNG",
    "CTDNGSS_TONGHOP",
    "CTDNHOMNG",
    "CTHDTHN",
    "DANHSACHXEMHOCPHI_TONGHOP",
    "DGRL_KET_QUA_DANH_GIA_TONGHOP",
    "DGRL_KQ_CAP_TH_TONGHOP",
    "DGRL_KQ_TONG_HOP_TONGHOP",
    "DGRL_TD_MUC_XEP_LOAI_TONGHOP",
    "DIEMNH",
    "DIEMNOHP_TONGHOP",
    "DIEMTH",
    "DIEM_I_TONGHOP",
    "DKHUNGTCTN",
    "DLOPTN",
    "DOIMAMH",
    "DTDLOAICC",
    "DTDQUYDOI",
    "DTDXEPLOAI",
    "DTDXEPLOAIRL",
    "GNGAYHK",
    "HCHITIETHOCPHI_TONGHOP",
    "HDNK_TD_PHAN_LOAI_HD",
    "KBANGKENCKH_TONGHOP",
    "KDMDETAICH_TONGHOP",
    "KDMDETAINCQ_TONGHOP",
    "KDMDETAISVNCKHCQ_TONGHOP",
    "KDMDETAI_TONGHOP",
    "KSVTHUCHIENDETAICH_TONGHOP",
    "KSVTHUCHIENDETAINCQ_TONGHOP",
    "KSVTHUCHIENDETAI_TONGHOP",
    "STDSV",
    "STDTD",
})


@app.get("/api/v1/tables")
def list_tables():
    return {"tables": sorted(TABLES)}


@app.get("/api/v1/tables/{table_name}")
def read_table(
    table_name: str,
    limit: Annotated[int, Query(ge=1, le=1000)] = 500,
    cursor: Annotated[str | None, Query(pattern=r"^\([0-9]{1,10},[0-9]{1,5}\)$")] = None,
    updated_after: datetime | None = None,
):
    table_name = table_name.upper()
    if table_name not in TABLES:
        raise HTTPException(404, "Unknown mock table")

    dsn = os.getenv("DATABASE_URL")
    if not dsn:
        raise HTTPException(503, "Database connection is not configured")

    snapshot_at = None
    snapshot_value = os.getenv("UNI_MOCK_SNAPSHOT_AT")
    if table_name == "STDSV":
        snapshot_value = os.getenv("UNI_MOCK_STDSV_SNAPSHOT_AT") or snapshot_value
    elif table_name == "DIEMNOHP_TONGHOP":
        snapshot_value = os.getenv("UNI_MOCK_DIEMNOHP_SNAPSHOT_AT") or snapshot_value
    if snapshot_value:
        try:
            snapshot_at = datetime.fromisoformat(snapshot_value)
            if snapshot_at.utcoffset() is None:
                raise ValueError("snapshot timezone is required")
        except ValueError as exc:
            raise HTTPException(503, "Invalid snapshot timestamp") from exc
        if updated_after is not None:
            if updated_after.utcoffset() is None:
                raise HTTPException(422, "updated_after must include a timezone")
            if snapshot_at <= updated_after:
                return {"data": [], "pagination": {"has_more": False, "next_cursor": None}}

    table = sql.Identifier("public", table_name)
    # The mock tables have no declared keys. CTID works while the fixture is static.
    query = sql.SQL("SELECT t.ctid::text, to_jsonb(t) FROM {} AS t").format(table)
    params = []
    if cursor is not None:
        query += sql.SQL(" WHERE t.ctid > %s::tid")
        params.append(cursor)
    query += sql.SQL(" ORDER BY t.ctid LIMIT %s")
    params.append(limit + 1)

    try:
        with psycopg.connect(dsn, connect_timeout=5) as conn:
            conn.read_only = True
            rows = conn.execute(query, params).fetchall()
    except psycopg.Error as exc:
        logger.warning(
            "Table %s query failed (%s, SQLSTATE %s)",
            table_name, type(exc).__name__, exc.sqlstate,
        )
        raise HTTPException(503, "Table data is unavailable") from exc

    page = rows[:limit]
    has_more = len(rows) > limit
    return {
        "data": [
            {**record, "record_id": f"{snapshot_value}:{row_location}", "updated_at": snapshot_at}
            if snapshot_at is not None else record
            for row_location, record in page
        ],
        "pagination": {
            "has_more": has_more,
            "next_cursor": page[-1][0] if has_more else None,
        },
    }
