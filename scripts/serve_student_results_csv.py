"""Serve a bounded CSV snapshot for the student course results Bronze load test."""

import argparse
import csv
import hmac
import json
import os
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import islice
from pathlib import Path
from urllib.parse import parse_qs, urlsplit


PAGE_SIZE = 500
SCHEMA_PATH = (
    Path(__file__).resolve().parents[1]
    / "lakehouse/api_models/definitions/student_course_results.schema.json"
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv_path", type=Path)
    parser.add_argument("--rows", type=int, default=10_000, help="Maximum rows per sync")
    parser.add_argument("--resume-by-row", action="store_true",
                        help="Use a timestamp watermark to continue through the full CSV")
    parser.add_argument("--start-after-row", type=int, default=0,
                        help="Start a fresh resumable profile after this committed CSV record")
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8091)
    args = parser.parse_args()
    token = os.environ.get("CSV_TEST_BEARER_TOKEN")
    if not token or args.rows < 1:
        parser.error("Set CSV_TEST_BEARER_TOKEN and specify a positive row limit")
    if args.start_after_row < 0 or (args.start_after_row and not args.resume_by_row):
        parser.error("--start-after-row requires --resume-by-row and a non-negative row number")
    expected_auth = f"Bearer {token}".encode()

    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))["properties"]
    header = schema["data"]["items"]["required"][:-2]
    stat = args.csv_path.stat()
    snapshot = f"{stat.st_mtime_ns}-{stat.st_size}"
    snapshot_time = datetime.fromtimestamp(stat.st_mtime, timezone.utc)
    timestamp = snapshot_time.isoformat()
    offsets = []
    count = 0
    with args.csv_path.open(encoding="utf-8-sig", newline="") as source:
        # readline iteration preserves tell() and supports quoted multiline records.
        reader = csv.reader(iter(source.readline, ""), strict=True)
        if next(reader, None) != header:
            parser.error("CSV header does not match the model column names and order")
        while args.resume_by_row or count < args.rows:
            index = count
            offset = source.tell() if index % PAGE_SIZE == 0 else None
            row = next(reader, None)
            if row is None:
                break
            if len(row) != len(header):
                parser.error(f"Unexpected field count at CSV record {index + 1}")
            if offset is not None:
                offsets.append(offset)
            count += 1
    if args.start_after_row > count:
        parser.error("--start-after-row exceeds the CSV record count")

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_GET(self):
            if not hmac.compare_digest(
                self.headers.get("Authorization", "").encode(), expected_auth
            ):
                self.send_error(401)
                return
            request = urlsplit(self.path)
            if request.path != "/student-course-results":
                self.send_error(404)
                return
            query = parse_qs(request.query)
            try:
                page = int(query.get("page", ["1"])[0])
                limit = int(query.get("limit", [str(PAGE_SIZE)])[0])
                if page < 1 or not 1 <= limit <= PAGE_SIZE:
                    raise ValueError
                updated_after = query.get("updated_after", [None])[0]
                after = datetime.fromisoformat(updated_after.replace("Z", "+00:00")) if updated_after else None
                base = args.start_after_row
                unchanged = False
                if args.resume_by_row and after is not None:
                    if after.tzinfo is None or not snapshot_time < after <= snapshot_time + timedelta(microseconds=count):
                        self.send_error(409, "Cursor does not match this snapshot; use a new API profile")
                        return
                    elapsed = after - snapshot_time
                    base = (elapsed.days * 86_400 + elapsed.seconds) * 1_000_000 + elapsed.microseconds
                    if base < args.start_after_row:
                        self.send_error(409, "Cursor precedes --start-after-row")
                        return
                elif after is not None:
                    unchanged = after >= snapshot_time
            except (TypeError, ValueError):
                self.send_error(400)
                return

            batch_end = min(base + args.rows, count)
            start = base + (page - 1) * limit
            end = min(start + limit, batch_end)
            rows = []
            if start < end and not unchanged:
                with args.csv_path.open(encoding="utf-8-sig", newline="") as source:
                    current = os.fstat(source.fileno())
                    if (current.st_mtime_ns, current.st_size) != (
                        stat.st_mtime_ns, stat.st_size
                    ):
                        self.send_error(409)
                        return
                    checkpoint = start // PAGE_SIZE
                    source.seek(offsets[checkpoint])
                    skip = start % PAGE_SIZE
                    reader = csv.reader(iter(source.readline, ""), strict=True)
                    for index, row in enumerate(
                        islice(reader, skip, skip + end - start), start + 1
                    ):
                        rows.append(dict(
                            zip(header, row, strict=True),
                            record_id=f"{snapshot}:{index}",
                            updated_at=(snapshot_time + timedelta(microseconds=index)).isoformat()
                            if args.resume_by_row else timestamp,
                        ))
            body = json.dumps({
                "source_system": "csv_snapshot",
                "dataset": schema["dataset"]["const"],
                "schema_version": schema["schema_version"]["const"],
                "generated_at": timestamp,
                "data": rows,
                "pagination": {"has_more": not unchanged and end < batch_end},
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with ThreadingHTTPServer((args.bind, args.port), Handler) as server:
        scope = f" (up to {args.rows} per sync)" if args.resume_by_row else ""
        print(f"Serving {count} records on {args.bind}:{server.server_port}{scope}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
