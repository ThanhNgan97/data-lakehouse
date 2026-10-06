"""Read source-scoped records from Trino after the Gold mart is committed."""

from typing import Any

import requests


def load_gold_records(
    source_file_id: int,
    base_url: str = "http://trino:8080",
    catalog: str = "lakehouse",
    schema: str = "gold",
    table: str = "kpi_chi_tiet_dashboard",
    timeout: int = 20,
) -> list[dict[str, Any]]:
    source_id = int(source_file_id)
    response = requests.post(
        f"{base_url.rstrip('/')}/v1/statement",
        data=f"SELECT * FROM {catalog}.{schema}.{table} WHERE source_file_id = {source_id}",
        headers={
            "X-Trino-User": "auto-dashboard",
            "X-Trino-Catalog": catalog,
            "X-Trino-Schema": schema,
        },
        timeout=timeout,
    )
    response.raise_for_status()
    payload = response.json()
    columns = payload.get("columns")
    rows = list(payload.get("data") or [])
    while payload.get("nextUri"):
        response = requests.get(payload["nextUri"], timeout=timeout)
        response.raise_for_status()
        payload = response.json()
        columns = columns or payload.get("columns")
        rows.extend(payload.get("data") or [])
    if payload.get("error"):
        raise RuntimeError(payload["error"].get("message", "Trino query failed"))
    names = [column["name"] for column in (columns or [])]
    return [dict(zip(names, row)) for row in rows]
