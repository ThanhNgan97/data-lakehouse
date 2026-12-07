import logging
import os
from typing import Annotated

import psycopg
from fastapi import FastAPI, HTTPException, Query
from psycopg import sql
from psycopg.rows import dict_row

app = FastAPI(title="University Mock API", version="1.0.0")
logger = logging.getLogger(__name__)


@app.get("/api/v1/students")
def list_students(
    limit: Annotated[int, Query(ge=1, le=1000)] = 500,
    cursor: Annotated[int | None, Query(ge=-(2**63), le=2**63 - 1)] = None,
):
    dsn = os.getenv("DATABASE_URL")
    if not dsn:
        raise HTTPException(503, "Database connection is not configured")

    key_name = os.getenv("UNI_MOCK_STUDENT_KEY", "id")
    key = sql.Identifier(key_name)
    table = sql.Identifier(
        os.getenv("UNI_MOCK_SCHEMA", "public"),
        os.getenv("UNI_MOCK_STUDENTS_TABLE", "students"),
    )
    query = sql.SQL("SELECT * FROM {}").format(table)
    params = []
    if cursor is not None:
        query += sql.SQL(" WHERE {} > %s").format(key)
        params.append(cursor)
    query += sql.SQL(" ORDER BY {} LIMIT %s").format(key)
    params.append(limit + 1)

    try:
        with psycopg.connect(dsn, connect_timeout=5, row_factory=dict_row) as conn:
            conn.read_only = True
            rows = conn.execute(query, params).fetchall()
    except psycopg.Error as exc:
        logger.warning("Student query failed (%s)", type(exc).__name__)
        raise HTTPException(503, "Student data is unavailable") from exc

    data = rows[:limit]
    has_more = len(rows) > limit
    return {
        "data": data,
        "pagination": {
            "has_more": has_more,
            "next_cursor": str(data[-1][key_name]) if has_more else None,
        },
    }
