"""C1 offline regression driver. Uses an existing Airflow container; no DAG runs."""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import unittest
from unittest.mock import patch
from uuid import uuid4


ROOT = Path(__file__).resolve().parent.parent
BASELINE = "f3856c5"  # Reviewed API integration, before Universal changes.
MODULES = ("test_universal_regression", "test_relational_context",
           "test_universal_tabular_routing", "test_ai_dataset_router_documents")
DEFERRED = ["live KPI extraction/Spark/predictive outputs", "live Generic Silver/Gold output parity",
            "live relational join/output parity", "Spark dataframe DQ/dedup/conflict suites",
            "supported Silver-only/no-Gold lifecycle", "live dashboard import and cache behavior",
            "backend table-name test (backend not mounted; not silently counted as PASS)"]


def dump(path, value):
    Path(path).write_text(json.dumps(value, indent=2, ensure_ascii=True), encoding="utf-8")


def fingerprints():
    paths = ["lakehouse/dags/universal_lakehouse_pipeline.py",
        "lakehouse/spark/tests/test_universal_regression.py", "scripts/verify_universal_regression.py",
        "lakehouse/spark/spark_generic_dynamic_processor.py", "lakehouse/spark/spark_silver_to_gold.py",
        "lakehouse/spark/spark_predictive_analysis.py", "lakehouse/spark/service_preflight.py",
        "lakehouse/spark/ai_dataset_router.py", "lakehouse/spark/relational_context.py",
        "lakehouse/spark/spark_relational_context_processor.py",
        "lakehouse/spark/superset_dynamic_provisioner.py", "lakehouse/spark/generic_silver_merge.py"]
    paths += ["lakehouse/spark/tests/" + m + ".py" for m in MODULES[1:]]
    return {p: hashlib.sha256((ROOT / p).read_bytes()).hexdigest() for p in paths}


def blockers():
    result = []
    checks = {
        "hardcoded_warehouse": ("s3a://university-lakehouse/iceberg-warehouse", [
            "spark_generic_dynamic_processor.py", "spark_silver_to_gold.py", "spark_predictive_analysis.py"]),
        "fixed_postgres_probe": ('_tcp_ready("postgres", 5432)', ["service_preflight.py"]),
    }
    for category, (needle, files) in checks.items():
        for name in files:
            p = ROOT / "lakehouse/spark" / name
            for number, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1):
                if needle in line:
                    result.append({"category": category, "file": p.relative_to(ROOT).as_posix(), "line": number})
    p = ROOT / "lakehouse/dags/universal_lakehouse_pipeline.py"
    for number, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1):
        if 'superset_url="http://superset:8088"' in line:
            result.append({"category": "fixed_live_superset_endpoint", "file": p.relative_to(ROOT).as_posix(), "line": number})
    return result


class RecordedResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.receipts = []

    def record(self, test, status, detail=None):
        self.receipts.append({"test": test.id(), "status": status, "detail": detail})

    def addSuccess(self, test):
        super().addSuccess(test)
        self.record(test, "passed")

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self.record(test, "failed", self._exc_info_to_string(err, test))

    def addError(self, test, err):
        super().addError(test, err)
        self.record(test, "error", self._exc_info_to_string(err, test))

    def addSkip(self, test, reason):
        super().addSkip(test, reason)
        self.record(test, "not_verified", reason)

    def addExpectedFailure(self, test, err):
        super().addExpectedFailure(test, err)
        self.record(test, "known_gap", self._exc_info_to_string(err, test))

    def addUnexpectedSuccess(self, test):
        super().addUnexpectedSuccess(test)
        self.record(test, "review_required", "Known-gap behavior changed; review the expectation")


def inside(output):
    violations = []
    def blocked(category):
        def refuse(*args, **kwargs):
            # Never persist arguments: attempted requests can contain credentials.
            violations.append(category)
            raise AssertionError("C1 forbids external side effects: " + category)
        return refuse
    report = {"scope": "C1_OFFLINE_ONLY", "status": "running", "deferred": DEFERRED,
              "live_dag_executed": False, "live_dashboard_imported": False}
    dump(output, report)
    try:
        with ExitStack() as stack:
            for target, category in (("socket.socket.connect", "network_connect"),
                    ("socket.socket.sendto", "network_sendto"),
                    ("requests.sessions.Session.request", "http"),
                    ("boto3.client", "storage_client"), ("psycopg2.connect", "postgres"),
                    ("sqlalchemy.engine.Engine.connect", "sql_metadata_connect"),
                    ("subprocess.Popen", "subprocess"),
                    ("pyspark.sql.SparkSession.Builder.getOrCreate", "spark_session")):
                stack.enter_context(patch(target, side_effect=blocked(category)))
            suite = unittest.defaultTestLoader.loadTestsFromNames(MODULES)
            result = unittest.TextTestRunner(verbosity=2, resultclass=RecordedResult).run(suite)
        if not result.wasSuccessful() or violations:
            status = "FAILED_OR_REVIEW_REQUIRED"
        elif result.skipped:
            status = "INCOMPLETE"
        elif result.expectedFailures:
            status = "C1_PASS_WITH_KNOWN_GAPS"
        else:
            status = "C1_UNIT_PASS"
        report.update(status=status, tests_run=result.testsRun,
            passed=sum(r["status"] == "passed" for r in result.receipts),
            known_gaps=len(result.expectedFailures), not_verified=len(result.skipped),
            failed=len(result.failures), errors=len(result.errors),
            unexpected_successes=len(result.unexpectedSuccesses), guard_violations=violations,
            receipts=result.receipts, c2_ready=False,
            conclusion="Unit result only; no full C acceptance or no-Gold support inferred")
        dump(output, report)
        return 0 if status in ("C1_PASS_WITH_KNOWN_GAPS", "C1_UNIT_PASS") else 1
    except Exception as exc:
        report.update(status="STOP_TEST_ENVIRONMENT", error_type=type(exc).__name__, guard_violations=violations)
        dump(output, report)
        raise


def run(argv, **kwargs):
    result = subprocess.run(argv, cwd=ROOT, capture_output=True, **kwargs)
    if result.returncode:
        raise RuntimeError("Command failed: " + argv[0] + " (exit " + str(result.returncode) + ")")
    return result.stdout


def host(args):
    if not re.fullmatch("[A-Za-z0-9_.-]+", args.container):
        raise ValueError("Invalid existing container name")
    tag = uuid4().hex[:10]
    folder = ROOT / ".runtime/universal-api/regression" / tag
    folder.mkdir(parents=True)
    report = {"status": "running", "scope": "C1_OFFLINE_ONLY", "container": args.container,
              "deferred": DEFERRED, "c2_ready": False, "read_only_application": True}
    before = fingerprints()
    dump(folder / "source-sha256.json", before)
    dump(folder / "c2-blockers.json", blockers())
    try:
        data = json.loads(run(["docker", "inspect", args.container]))[0]
        if not data["State"]["Running"]:
            raise RuntimeError("Existing Airflow container is not running; no service startup attempted")
        report["container_id"] = data["Id"]
        baseline_sha = run(["git", "rev-parse", BASELINE + "^{commit}"]).decode().strip()
        blob = run(["git", "show", baseline_sha + ":lakehouse/dags/universal_lakehouse_pipeline.py"])
        (folder / "baseline-universal.py").write_bytes(blob)
        report["baseline_commit"] = baseline_sha
        report["baseline_dag_sha256"] = hashlib.sha256(blob).hexdigest()
        components = {}
        for name in ("ai_dataset_router.py", "generic_silver_merge.py", "relational_context.py",
                     "superset_dynamic_provisioner.py"):
            relative = "lakehouse/spark/" + name
            original = run(["git", "show", baseline_sha + ":" + relative]).replace(b"\r\n", b"\n")
            current = (ROOT / relative).read_bytes().replace(b"\r\n", b"\n")
            components[relative] = {"baseline_sha256_lf": hashlib.sha256(original).hexdigest(),
                "current_sha256_lf": hashlib.sha256(current).hexdigest(), "unchanged": original == current}
        report["baseline_components"] = components
        if not all(value["unchanged"] for value in components.values()):
            raise RuntimeError("Baseline component changed; review expected-gap classification first")
        remote = "/tmp/universal-c1-" + tag
        run(["docker", "exec", args.container, "mkdir", "-p", remote])
        sources = [(Path(__file__).resolve(), "runner.py"),
            (ROOT / "lakehouse/spark/tests/test_universal_regression.py", "test_universal_regression.py"),
            (folder / "baseline-universal.py", "baseline-universal.py")]
        for source, name in sources:
            run(["docker", "cp", str(source), args.container + ":" + remote + "/" + name])
        command = ["docker", "exec", "-e", "PYTHONDONTWRITEBYTECODE=1", "-e", "GEMINI_API_KEY=",
            "-e", "AIRFLOW__METRICS__STATSD_ON=False", "-e", "AIRFLOW__CORE__LOAD_EXAMPLES=False",
            "-e", "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:///" + remote + "/metadata-unused.db",
            "-e", "PYTHONPATH=" + remote + ":/opt/airflow/spark:/opt/airflow/spark/tests",
            "-e", "UNIVERSAL_C1_BASELINE_DAG=" + remote + "/baseline-universal.py",
            "-e", "UNIVERSAL_C1_DAG_FILE=/opt/airflow/dags/universal_lakehouse_pipeline.py",
            args.container, "python", remote + "/runner.py", "--inside", "--output", remote + "/result.json"]
        result = subprocess.run(command, cwd=ROOT, capture_output=True, timeout=180)
        (folder / "unit-tests.log").write_bytes(result.stdout + result.stderr)
        run(["docker", "cp", args.container + ":" + remote + "/result.json", str(folder / "result.json")])
        detail = json.loads((folder / "result.json").read_text())
        unchanged = before == fingerprints()
        report.update(status=detail["status"], result=detail,
                      source_unchanged=unchanged, c2_blockers=blockers())
        if result.returncode or not unchanged:
            raise RuntimeError("C1 tests failed/incomplete or source changed; inspect unit-tests.log")
    except Exception as exc:
        if report["status"] == "running":
            report["status"] = "STOP_ENVIRONMENT"
        report["error_type"] = type(exc).__name__
        raise
    finally:
        dump(folder / "report.json", report)
        print("UNIVERSAL_C1_REPORT=" + str(folder / "report.json"))
        print("UNIVERSAL_C1_STATUS=" + report["status"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--container", default="demo-airflow-scheduler")
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--output", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.inside:
        if args.output is None:
            parser.error("--output required inside test container")
        raise SystemExit(inside(args.output))
    host(args)


if __name__ == "__main__":
    main()
