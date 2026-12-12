"""Read Airflow timings for the original 40-source API batch."""

from argparse import ArgumentParser
from collections import Counter
import csv
from math import ceil
from pathlib import Path
import re
from statistics import median
import sys


DAG_ID = "universal_lakehouse_pipeline"
FIRST_RUN = "portal_api__19__0c761911d198"
LAST_RUN = "portal_api__58__692e5e6b3a12"
SOURCE_IDS = set(range(19, 59))
STAGES = {
    "preflight_s": ("api_flow.api_preflight",),
    "bronze_s": ("api_flow.ingest_bronze",),
    "gx_bronze_s": ("api_flow.gx_validate_bronze",),
    "silver_build_s": ("api_flow.prepare_silver_candidate_spark", "api_flow.prepare_silver_candidate"),
    "gx_silver_s": ("api_flow.gx_validate_silver",),
    "silver_publish_s": ("api_flow.publish_silver_candidate",),
    "dbt_build_s": ("api_gold.build_candidate",),
    "gold_validate_s": ("api_gold.validate_candidate",),
    "gx_gold_s": ("api_gold.gx_validate",),
    "gx_reconcile_s": ("api_gold.gx_reconcile",),
    "gold_publish_s": ("api_gold.publish",),
}


def duration(start, finish):
    return round((finish - start).total_seconds(), 3) if start and finish and finish >= start else None


def parse_ingest_log(log_root, run_id):
    directory = (
        log_root / f"dag_id={DAG_ID}" / f"run_id={run_id}" / "task_id=api_flow.ingest_bronze"
    )
    attempts = [
        (int(match[1]), path) for path in directory.glob("attempt=*.log")
        if (match := re.fullmatch(r"attempt=(\d+)\.log", path.name))
    ]
    if not attempts:
        return None, None
    try:
        with max(attempts)[1].open(encoding="utf-8", errors="replace") as log:
            count, status = None, None
            for line in log:
                if match := re.search(r"\bSOURCE_RECORD_COUNT=(\d+)\b", line):
                    count = int(match[1])
                if match := re.search(r"\bINGESTION_STATUS=([A-Z_]+)\b", line):
                    status = match[1]
            return count, status
    except OSError:
        return None, None


def report_row(run, session, log_root):
    tasks = {task.task_id: task for task in run.get_task_instances(session=session)}
    bronze = tasks.get("api_flow.ingest_bronze")
    publish = tasks.get("api_gold.publish")
    published = publish is not None and publish.state == "success"
    rows, ingestion = parse_ingest_log(log_root, run.run_id)
    bronze_seconds = duration(bronze.start_date, bronze.end_date) if bronze and bronze.state == "success" else None
    conf = run.conf or {}
    return {
        "source_id": int(conf["source_id"]),
        "dataset_id": conf.get("dataset_id"),
        "model_version": conf.get("model_version"),
        "run_id": run.run_id,
        "run_state": run.state,
        "bronze_state": bronze.state if bronze else None,
        "ingestion_status": ingestion,
        "publish_state": publish.state if publish else None,
        "rows_fetched": rows,
        "submitted_at": run.execution_date.isoformat(),
        "started_at": run.start_date.isoformat() if run.start_date else None,
        "ended_at": run.end_date.isoformat() if run.end_date else None,
        "queue_s": duration(run.execution_date, run.start_date),
        "run_to_gold_s": duration(run.start_date, publish.end_date) if published else None,
        "dag_s": duration(run.start_date, run.end_date),
        "bronze_rows_per_s": round(rows / bronze_seconds, 2) if rows is not None and bronze_seconds else None,
        **{
            field: next(
                (duration(tasks[name].start_date, tasks[name].end_date)
                 for name in names if name in tasks and tasks[name].state == "success"),
                None,
            )
            for field, names in STAGES.items()
        },
    }


def print_summary(rows, runs, stream):
    states = Counter(row["run_state"] for row in rows)
    published = [row for row in rows if row["publish_state"] == "success"]
    print(f"Run tìm thấy: {len(rows)}/40 | Publish Gold: {len(published)}", file=stream)
    print("Trạng thái run: " + ", ".join(f"{state}={count}" for state, count in sorted(states.items())), file=stream)
    print(f"NO_CHANGE xác nhận từ log: {sum(row['ingestion_status'] == 'NO_CHANGE' for row in rows)}", file=stream)
    if all(run.end_date and run.state in {"success", "failed"} for run in runs) and len(runs) == 40:
        wall_time = duration(runs[0].execution_date, max(run.end_date for run in runs))
        if wall_time is not None:
            print(f"Từ lúc gửi run đầu đến khi tất cả run kết thúc: {wall_time:,.2f} s", file=stream)
    for field in ("queue_s", "run_to_gold_s", *STAGES):
        population = rows if field == "queue_s" else published
        values = sorted(row[field] for row in population if row[field] is not None)
        if values:
            print(
                f"{field:20} n={len(values):2}  p50={median(values):9.2f} s"
                f"  p95={values[ceil(len(values) * 0.95) - 1]:9.2f} s",
                file=stream,
            )
    measured = [row for row in published if row["rows_fetched"] is not None and row["bronze_s"]]
    if measured:
        count = sum(row["rows_fetched"] for row in measured)
        total = sum(row["bronze_s"] for row in measured)
        print(f"Bronze: {count:,} dòng trên {len(measured)} run có log | {count / total:,.2f} dòng/s", file=stream)
    slowest = sorted((row for row in published if row["run_to_gold_s"] is not None),
                     key=lambda row: row["run_to_gold_s"], reverse=True)[:5]
    if slowest:
        print("5 run lâu nhất đến Gold:", file=stream)
        for row in slowest:
            print(f"  {row['dataset_id']}: {row['run_to_gold_s']:,.2f} s ({row['run_id']})", file=stream)


def batch_runs(session, model):
    base = session.query(model).filter_by(dag_id=DAG_ID)
    first = base.filter_by(run_id=FIRST_RUN).one_or_none()
    last = base.filter_by(run_id=LAST_RUN).one_or_none()
    if first is None or last is None:
        raise SystemExit("Không tìm thấy hai run đầu/cuối của batch trong Airflow.")
    candidates = base.filter(model.execution_date.between(first.execution_date, last.execution_date)).order_by(
        model.execution_date
    ).all()
    runs = {}
    for run in candidates:
        match = re.fullmatch(r"portal_api__(\d+)__[0-9a-f]+", run.run_id)
        source_id = int(match[1]) if match else None
        if source_id not in SOURCE_IDS:
            continue
        if source_id in runs:
            raise SystemExit(f"Có nhiều run cho source_id={source_id} trong cửa sổ batch.")
        runs[source_id] = run
    if missing := SOURCE_IDS - runs.keys():
        print(f"Thiếu source_id trong lịch sử: {sorted(missing)}", file=sys.stderr)
    return list(runs.values())


def main():
    from airflow.configuration import conf
    from airflow.models.dagrun import DagRun
    from airflow.utils.session import create_session

    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--csv", action="store_true", help="Ghi chi tiết từng run ra stdout, tóm tắt ra stderr.")
    args = parser.parse_args()
    log_root = Path(conf.get("logging", "base_log_folder"))
    with create_session() as session:
        runs = batch_runs(session, DagRun)
        rows = [report_row(run, session, log_root) for run in runs]
        print_summary(rows, runs, sys.stderr if args.csv else sys.stdout)
    if args.csv:
        writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
