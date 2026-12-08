"""Read configured HTTP sources and write unregistered batches to Bronze."""

import hashlib
import json
import os
from datetime import datetime, timezone
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from api_models import extract_records
from http_adapter import HttpAdapter
from pagination import CursorPagination, OffsetLimitPagination, PageLimitPagination


def fetch_source(url, token, options, *, model=None, updated_after=None, page_limit=500, first_page_only=False):
    path = options.get("records_path", "")
    mode = options.get("pagination_mode", "cursor" if model else "none")
    mapping = options.get("field_mapping", {})

    def normalize(payload):
        envelope = dict(payload) if isinstance(payload, dict) else {}
        if model:
            canonical_fields = {value: key for key, value in model.source_to_canonical.items()}
            envelope.setdefault("source_system", "api")
            envelope.setdefault("generated_at", datetime.now(timezone.utc).isoformat())
            envelope["dataset"] = model.dataset
            envelope["schema_version"] = model.schema_version
        records = extract_records(payload, path)
        if model and mapping:
            translated = []
            for row in records:
                record = {canonical_fields[mapping[key]] if key in mapping else key: value for key, value in row.items()}
                if len(record) != len(row):
                    raise ValueError("API mapping maps more than one source value to the same field")
                translated.append(record)
            records = translated
        envelope["data"] = records
        return envelope

    if mode == "none":
        if updated_after:
            parts = urlsplit(url)
            query = dict(parse_qsl(parts.query, keep_blank_values=True))
            query["updated_after"] = updated_after
            url = urlunsplit(parts._replace(query=urlencode(query)))
        return normalize(HttpAdapter(url, api_key=token).fetch_once())
    strategy = {
        "cursor": CursorPagination,
        "page": PageLimitPagination,
        "offset": OffsetLimitPagination,
    }[mode]
    adapter = HttpAdapter(
        url, api_key=token, updated_after=updated_after,
        page_limit=page_limit, pagination_strategy=strategy(),
    )
    return adapter.fetch(normalize_payload=normalize, first_page_only=first_page_only)


def ingest_unregistered():
    import pandas as pd
    import pyarrow as pa
    from bronze_writer import write_parquet_object

    source_id = int(os.environ["SOURCE_PROFILE_ID"])
    run_key = hashlib.sha256(os.environ["AIRFLOW_RUN_ID"].encode()).hexdigest()[:24]
    payload = fetch_source(
        os.environ["SOURCE_API_URL"],
        os.getenv("SOURCE_API_KEY"),
        json.loads(os.getenv("SOURCE_OPTIONS", "{}")),
    )
    records = payload["data"]
    if records:
        rows = pd.DataFrame(records)
        if not len(rows.columns):
            raise ValueError("API records have no fields to write to Parquet")
        for column in rows.columns:
            values = [record.get(column) for record in records]
            try:
                pa.array(values)
            except (pa.ArrowInvalid, pa.ArrowTypeError):
                # Parquet requires a single type per column. Keep mixed JSON values reversible.
                rows[column] = [json.dumps(value, ensure_ascii=False) if value is not None else None for value in values]
        key = f"bronze/api/unregistered/source_id={source_id}/batch_id={run_key}/data.parquet"
        _, count = write_parquet_object(rows, key)
        print(f"BRONZE_OBJECT_KEY={key} BRONZE_RECORD_COUNT={count}")
    else:
        print("BRONZE_RECORD_COUNT=0")
