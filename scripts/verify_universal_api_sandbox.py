"""Prepare by default. --run explicitly creates/runs the owned API sandbox.

No application Compose overlay, production DAG trigger or implicit cleanup.
--cleanup removes only this plan's containers/network; bucket/evidence remain.
"""
import argparse
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import secrets
import sqlite3
import shutil
import subprocess
import sys
import time
from uuid import uuid4


ROOT = Path(__file__).resolve().parent.parent
BASELINE_COMMIT = "b3fd26a9c4abc45fa3004008be5e660c47f04798"
FILE_BASELINE_COMMIT = "f3856c5"
FILE_BASELINES = ("spark_generic_dynamic_processor.py", "spark_silver_to_gold.py",
                  "spark_predictive_analysis.py", "spark_relational_context_processor.py")
BASELINE_HASHES = {
    "learning_outcomes": "76c2617ea33076e119b82275a5a12e0959bb26a92a8446294e54563622b402fd",
    "teaching_progress": "72f402691ef7ba1b6962a23ae3c3bd9892fbaef669463f582c5f28f800c50547",
}
SERVICES = {"sb-nessie", "sb-trino", "sb-worker", "sb-mock", "sb-runner", "sb-postgres"}
POSTGRES_IMAGE = "timescale/timescaledb@sha256:6343bdc87ca132c6b53acb26113a6bad1821d188fa39975a745f32ddd9757634"
IMAGES = ["ghcr.io/projectnessie/nessie:0.104.5", "trinodb/trino:435",
          "lakehouse-dbt-runtime:core1.9.8-trino1.9.3", "custom-airflow:2.9.2"]
DEFAULT_MOCK_IMAGE = "lakehouse-ctu-ioc-mock-api:latest"
LEGACY_MOCK_IMAGE = "newdirection-ctu-ioc-mock-api"


def mock_image(plan):
    # Old plans retain their original image for ownership-scoped cleanup.
    image = plan.get("mock_image", LEGACY_MOCK_IMAGE)
    pattern = (r"[a-z0-9]+(?:[._-][a-z0-9]+)*(?::[0-9]+)?"
               r"(?:/[a-z0-9]+(?:[._-][a-z0-9]+)*)*"
               r"(?::[A-Za-z0-9_][A-Za-z0-9_.-]{0,127})?"
               r"(?:@sha256:[0-9a-f]{64})?")
    if not isinstance(image, str) or not re.fullmatch(pattern, image):
        raise ValueError("Invalid Mock API image reference")
    return image


def images_for(plan):
    return IMAGES + [mock_image(plan)] + ([POSTGRES_IMAGE] if plan.get("suite") == "files" else [])


def services_for(plan):
    return SERVICES if plan.get("suite", "api") == "files" else SERVICES - {"sb-postgres"}


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def write_json(path, value):
    Path(path).write_text(json.dumps(value, indent=2, ensure_ascii=True), encoding="utf-8")


def identities(tag):
    if not isinstance(tag, str) or not re.fullmatch("[0-9a-f]{10}", tag):
        raise ValueError("Invalid sandbox tag")
    return "lakehouse_universal_sandbox_" + tag, "universal-api-sandbox-" + tag


def validate_plan(plan, folder):
    project, bucket = identities(plan["tag"])
    if (plan.get("version") != 1 or plan.get("project") != project
            or plan.get("bucket") != bucket or plan.get("production_bucket") == bucket
            or folder.name != plan["tag"]):
        raise ValueError("Sandbox ownership/identity mismatch")
    if plan.get("suite", "api") not in ("api", "files"):
        raise ValueError("Unknown sandbox suite")
    mock_image(plan)
    if not re.fullmatch("[A-Za-z0-9_.-]+", plan.get("storage_network", "")):
        raise ValueError("Invalid existing storage network")
    from urllib.parse import urlsplit
    for key in ("s3_endpoint", "production_nessie_url"):
        url = urlsplit(plan[key])
        if (url.scheme != "http" or not url.hostname or url.username or url.password
                or url.query or url.fragment or any(c.isspace() for c in plan[key])):
            raise ValueError("Invalid infrastructure endpoint")
        if url.hostname in ("localhost", "127.0.0.1", "sb-nessie", "sb-trino"):
            raise ValueError("Existing infrastructure must use explicit container-reachable names")
    expected_fixtures = set(BASELINE_HASHES) | ({"kpi_cusc"} if plan.get("api_kpi") else set())
    if set(plan.get("fixture_rows", {})) != expected_fixtures:
        raise ValueError("Missing dataset fixture")
    if any(type(n) is not int or not 1 <= n <= 100 for n in plan["fixture_rows"].values()):
        raise ValueError("Sandbox fixture exceeds bounded acceptance size")
    return plan


def code_fingerprints():
    paths = {ROOT / "docker-compose.universal-api-sandbox.yml",
             ROOT / "scripts/verify_universal_api_sandbox.py",
             ROOT / "lakehouse/dags/universal_lakehouse_pipeline.py",
             ROOT / "lakehouse/trino/config.properties",
             ROOT / "lakehouse/spark/tests/kpi_forecast_reference.py",
             ROOT / "ctu_ioc_mock_api/app/main.py", ROOT / "ctu_ioc_mock_api/app/data/kpi_cusc.json",
             ROOT / "tests/fixtures/kpi/cusc_wma_forecast_synthetic.json",
             ROOT / "scripts/verify_kpi_dbt_sandbox.py"}
    paths.update((ROOT / "lakehouse/spark").glob("*.py"))
    paths.update((ROOT / "lakehouse/spark/java").glob("*.java"))
    paths.update((ROOT / "lakehouse/spark/contracts").glob("*.json"))
    paths.update(p for p in (ROOT / "lakehouse/dbt").rglob("*") if p.is_file()
                 and (p.suffix in (".py", ".sql", ".yml", ".txt") or p.name == "Dockerfile"))
    return {p.relative_to(ROOT).as_posix(): sha(p) for p in sorted(paths)}


def command(argv, env=None, timeout=60, log=None):
    result = subprocess.run(argv, cwd=ROOT, env=env, capture_output=True, timeout=timeout)
    if log:
        Path(log).write_bytes(result.stdout + result.stderr)
    if result.returncode:
        # Do not print captured Compose/SDK output, which may contain credentials.
        raise RuntimeError("Command failed (exit %s)%s" % (result.returncode,
                           "; inspect " + str(log) if log else "; no credentials echoed"))
    return result.stdout.decode("utf-8")


def prepare(args):
    selected_mock = mock_image({"mock_image": args.mock_image})
    if command(["git", "branch", "--show-current"]).strip() != "feature/universal-api-dbt":
        raise RuntimeError("Prepare from feature/universal-api-dbt only")
    tag = uuid4().hex[:10]
    project, bucket = identities(tag)
    folder = ROOT / ".runtime/universal-api/sandbox" / tag
    folder.mkdir(parents=True)
    for name in ("fixtures", "baseline", "catalog", "jobs", "airflow", "empty-dags"):
        (folder / name).mkdir()
    plan = {"version": 1, "tag": tag, "project": project, "bucket": bucket,
            "suite": args.suite, "mock_image": selected_mock,
            "storage_network": args.network, "s3_endpoint": args.s3_endpoint,
            "production_nessie_url": args.production_nessie_url,
            "production_bucket": args.production_bucket, "fixture_rows": {},
            "mock_key": secrets.token_hex(24), "pg_key": secrets.token_hex(24), "baseline_commit": BASELINE_COMMIT}
    for name, expected_hash in BASELINE_HASHES.items():
        original = ROOT / "ctu_ioc_mock_api/app/data" / (name + ".json")
        raw = original.read_bytes()
        records = json.loads(raw)["data"]
        if len({r["record_id"] for r in records}) != len(records):
            raise ValueError("Fixture record IDs are not unique")
        key_fields = ("program_code", "academic_year", "semester") if name == "learning_outcomes" else (
            "course_section_code", "academic_year", "semester")
        if (len({tuple(r[k] for k in key_fields) for r in records}) != len(records)
                or any(r.get("is_deleted", False) for r in records)):
            raise ValueError("Use unique, active fixture rows for initial full ingestion")
        plan["fixture_rows"][name] = len(records)
        (folder / "fixtures" / (name + ".json")).write_bytes(raw)
        source = subprocess.run(["git", "show", BASELINE_COMMIT +
            ":lakehouse/spark/spark_" + name + "_to_gold.py"], cwd=ROOT, capture_output=True, check=True).stdout
        if hashlib.sha256(source).hexdigest() != expected_hash:
            raise RuntimeError("Pinned independent baseline fingerprint mismatch")
        (folder / "baseline" / ("spark_" + name + "_to_gold.py")).write_bytes(source)
    if args.suite == "api":
        plan["api_kpi"] = True
        raw = (ROOT / "ctu_ioc_mock_api/app/data/kpi_cusc.json").read_bytes()
        plan["fixture_rows"]["kpi_cusc"] = len(json.loads(raw)["data"])
        (folder / "fixtures/kpi_cusc.json").write_bytes(raw)
        shutil.copyfile(ROOT / "tests/fixtures/kpi/cusc_wma_forecast_synthetic.json", folder / "fixtures/kpi-golden.json")
        shutil.copyfile(ROOT / "scripts/verify_kpi_dbt_sandbox.py", folder / "baseline/kpi-reference.py")
        override = {"services":{"sb-mock":{"volumes":[
            (folder / "fixtures/kpi_cusc.json").as_posix()+":/app/app/data/kpi_cusc.json:ro"]}}}
        write_json(folder / "compose.api-kpi.json", override)
        plan["api_kpi_override_sha256"] = sha(folder / "compose.api-kpi.json")
    validate_plan(plan, folder)
    options = {
        "connector.name": "iceberg", "iceberg.catalog.type": "nessie",
        "iceberg.nessie-catalog.uri": "http://sb-nessie:19120/api/v1",
        "iceberg.nessie-catalog.ref": "main",
        "iceberg.nessie-catalog.default-warehouse-dir": "s3a://" + bucket + "/iceberg-warehouse",
        "fs.native-s3.enabled": "true", "fs.hadoop.enabled": "false",
        "s3.endpoint": plan["s3_endpoint"], "s3.path-style-access": "true",
        "s3.aws-access-key": "${ENV:S3_ACCESS_KEY}", "s3.aws-secret-key": "${ENV:S3_SECRET_KEY}",
        "s3.region": "us-east-1",
    }
    (folder / "catalog/lakehouse.properties").write_text(
        "".join(k + "=" + v + "\n" for k, v in options.items()), encoding="utf-8")
    if args.suite == "files":
        bronze_source = (ROOT / 'lakehouse/spark/spark_bronze_to_silver.py').read_text(encoding='utf-8')
        if 's3a://university-lakehouse/' in bronze_source:
            raise RuntimeError('C2 KPI blocked: fixed production bucket paths remain in spark_bronze_to_silver.py')
        # Minimal executable source snapshot, not a repository/runtime clone.
        source = folder / "spark-src"
        source.mkdir()
        for p in (ROOT / "lakehouse/spark").glob("*.py"):
            shutil.copyfile(p, source / p.name)
        # The chronological oracle is an executable dependency of the file
        # suite, fingerprinted alongside the Spark sources (not all tests).
        (source / "tests").mkdir()
        shutil.copyfile(ROOT / "lakehouse/spark/tests/kpi_forecast_reference.py",
                        source / "tests/kpi_forecast_reference.py")
        for subdir in ("java", "contracts"):
            (source / subdir).mkdir()
            for p in (ROOT / "lakehouse/spark" / subdir).iterdir():
                if p.is_file() and p.suffix in (".java", ".json"):
                    shutil.copyfile(p, source / subdir / p.name)
        override = {"services": {"sb-runner": {"environment": {
            "PG_HOST": "sb-postgres", "PG_PORT": "5432", "PG_DATABASE": "sandbox_files", "PG_USER": "sandbox",
            "PG_PASSWORD": "${SANDBOX_PG_PASSWORD}", "UNIVERSAL_SUPERSET_MODE": "metadata_only",
            "SUPERSET_URL": "http://sandbox-superset-disabled:8088"},
            "volumes": [source.as_posix() + ":/opt/airflow/spark"]}}}
        write_json(folder / "compose.files.json", override)
        plan["prepared_override_sha256"] = sha(folder / "compose.files.json")
        plan["file_baseline_commit"] = command(["git", "rev-parse", FILE_BASELINE_COMMIT + "^{commit}"]).strip()
        plan["file_baseline_sha256"] = {}
        for name in FILE_BASELINES:
            raw = subprocess.run(["git", "show", plan["file_baseline_commit"] + ":lakehouse/spark/" + name],
                                 cwd=ROOT, capture_output=True, check=True).stdout
            (folder / "baseline" / name).write_bytes(raw)
            plan["file_baseline_sha256"][name] = hashlib.sha256(raw).hexdigest()
    plan["code_sha256"] = code_fingerprints()
    plan["prepared_files_sha256"] = {p.relative_to(folder).as_posix(): sha(p)
        for directory in ("fixtures", "baseline", "catalog") for p in (folder / directory).iterdir()}
    write_json(folder / "plan.json", plan)
    load_plan(folder / "plan.json")  # Validate the complete snapshot before reporting readiness.
    print("UNIVERSAL_SANDBOX_PLAN=" + str(folder / "plan.json"))
    print("SANDBOX_MOCK_IMAGE=" + selected_mock)
    print("PREPARED_ONLY=True; no Docker, bucket or pipeline changes")


def load_plan(path, check_code=True):
    path = Path(path).resolve()
    base = (ROOT / ".runtime/universal-api/sandbox").resolve()
    if path.name != "plan.json" or path.parent.parent != base:
        raise ValueError("Plan must be inside this repository's sandbox runtime directory")
    plan = validate_plan(json.loads(path.read_text(encoding="utf-8")), path.parent)
    if check_code and plan["code_sha256"] != code_fingerprints():
        raise RuntimeError("Source changed since preparation; prepare a fresh plan")
    if any(sha(path.parent / name) != digest for name, digest in plan["prepared_files_sha256"].items()):
        raise RuntimeError("Prepared fixture/config/baseline changed")
    if plan.get("api_kpi"):
        if sha(path.parent / "compose.api-kpi.json") != plan["api_kpi_override_sha256"]:
            raise RuntimeError("Prepared API KPI override changed")
    if plan.get("suite") == "files":
        if sha(path.parent / "compose.files.json") != plan["prepared_override_sha256"]:
            raise RuntimeError("Prepared C2 override changed")
        if check_code:
            for relative, digest in plan["code_sha256"].items():
                if relative.startswith("lakehouse/spark/") and sha(path.parent / "spark-src" / relative.removeprefix("lakehouse/spark/")) != digest:
                    raise RuntimeError("Prepared Spark source snapshot changed")
    return plan, path.parent


def environment(plan, folder):
    env = dict(os.environ)
    # Only these credential keys may be read from the existing local .env.
    source = ROOT / ".env"
    if source.exists():
        for line in source.read_text(encoding="utf-8-sig").splitlines():
            key, sep, value = line.partition("=")
            if sep and key.strip() in ("S3_ACCESS_KEY", "S3_SECRET_KEY"):
                env.setdefault(key.strip(), value.strip().strip("\"'"))
    if not env.get("S3_ACCESS_KEY") or not env.get("S3_SECRET_KEY"):
        raise RuntimeError("Provide existing Ozone S3_ACCESS_KEY and S3_SECRET_KEY locally")
    env.update(SANDBOX_TAG=plan["tag"], SANDBOX_PROJECT=plan["project"],
        SANDBOX_BUCKET=plan["bucket"], SANDBOX_DIR=folder.as_posix(),
        SANDBOX_STORAGE_NETWORK=plan["storage_network"], SANDBOX_S3_ENDPOINT=plan["s3_endpoint"],
        SANDBOX_MOCK_KEY=plan["mock_key"], SANDBOX_PRODUCTION_NESSIE_URL=plan["production_nessie_url"],
        SANDBOX_PRODUCTION_BUCKET=plan["production_bucket"],
        SANDBOX_MOCK_IMAGE=mock_image(plan), S3_REGION="us-east-1")
    env["SANDBOX_PG_PASSWORD"] = plan.get("pg_key", plan["mock_key"])
    return env


def compose(plan):
    cmd = ["docker", "compose", "-p", plan["project"], "-f",
           str(ROOT / "docker-compose.universal-api-sandbox.yml")]
    if plan.get("suite") == "files":
        folder = ROOT / ".runtime/universal-api/sandbox" / plan["tag"]
        cmd += ["-f", str(folder / "compose.files.json"), "--profile", "file-regression"]
    if plan.get("api_kpi"):
        folder = ROOT / ".runtime/universal-api/sandbox" / plan["tag"]
        cmd += ["-f", str(folder / "compose.api-kpi.json")]
    return cmd


def owned_containers(plan):
    ids = command(["docker", "ps", "-aq", "--filter", "label=com.docker.compose.project=" + plan["project"]]).split()
    if not ids:
        return []
    containers = json.loads(command(["docker", "inspect", *ids]))
    for container in containers:
        labels = container["Config"]["Labels"]
        if (labels.get("com.docker.compose.project") != plan["project"]
                or labels.get("com.docker.compose.service") not in services_for(plan)):
            raise RuntimeError("Unexpected container in sandbox project; no cleanup attempted")
    return containers


def host_preflight(plan, folder, env, allow_existing=False):
    if owned_containers(plan) and not allow_existing:
        raise RuntimeError("Sandbox already has containers; no reuse/retry of an existing attempt")
    projects = command(["docker", "ps", "-a", "--format", '{{.Label "com.docker.compose.project"}}']).splitlines()
    if any(p.startswith("lakehouse_universal_sandbox_") and p != plan["project"] for p in projects):
        raise RuntimeError("Another Universal sandbox exists; prevent shared storage-network DNS collisions")
    command(["docker", "network", "inspect", plan["storage_network"]])
    if env.get("SANDBOX_MOCK_IMAGE") != mock_image(plan):
        raise RuntimeError("Compose Mock API image differs from the saved plan")
    images = {}
    for name in images_for(plan):
        try:
            images[name] = json.loads(command(["docker", "image", "inspect", name]))[0]["Id"]
        except RuntimeError:
            raise RuntimeError("Required sandbox image is not available locally: " + name) from None
    command(compose(plan) + ["config", "--quiet"], env=env)
    return images


def wait_runner(plan, folder, env):
    """Require PID 1's child to reach sleep, not merely Docker's running state."""
    probe = (
        "from pathlib import Path; import sys; "
        "children=Path('/proc/1/task/1/children').read_text().split(); "
        "args=[Path('/proc/'+p+'/cmdline').read_bytes().split(bytes([0])) for p in children]; "
        "sys.exit(0 if any(a and a[0].split(b'/')[-1]==b'sleep' and b'infinity' in a for a in args) else 3)"
    )
    deadline = time.monotonic() + 60
    while True:
        runners = [c for c in owned_containers(plan)
                   if c["Config"]["Labels"]["com.docker.compose.service"] == "sb-runner"]
        if len(runners) != 1 or runners[0]["State"]["Status"] in ("exited", "dead"):
            if runners:
                log = subprocess.run(["docker", "logs", "--tail", "100", runners[0]["Id"]],
                                     cwd=ROOT, capture_output=True, timeout=15)
                (folder / "runner-startup.log").write_bytes(log.stdout + log.stderr)
            raise RuntimeError("Sandbox runner exited before initialization; inspect runner-startup.log")
        try:
            command(compose(plan) + ["exec", "-T", "sb-runner", "python", "-c", probe], env=env, timeout=10)
            return
        except RuntimeError:
            if time.monotonic() >= deadline:
                raise RuntimeError("Sandbox runner entrypoint did not reach its idle command") from None
        time.sleep(2)


def catalog_store_preflight(plan, env, log=None):
    """Probe only the owned generated directory; never application catalog mounts."""
    trinos = [c for c in owned_containers(plan)
              if c["Config"]["Labels"]["com.docker.compose.service"] == "sb-trino"]
    mounts = [m for c in trinos for m in c.get("Mounts", []) if m["Destination"] == "/etc/trino/catalog"]
    suffix = "/.runtime/universal-api/sandbox/" + plan["tag"] + "/catalog"
    if (len(trinos) != 1 or len(mounts) != 1 or not mounts[0].get("RW")
            or not mounts[0]["Source"].replace("\\", "/").rstrip("/").endswith(suffix)):
        raise RuntimeError("Trino catalog store must be writable in the owned sandbox directory")
    probe = "/etc/trino/catalog/.sandbox-writecheck-" + plan["tag"]
    # Tag is validated before this function; the probe is never a .properties file.
    shell = 'set -eu; test ! -e "' + probe + '"; (set -C; : > "' + probe + '"); rm -- "' + probe + '"'
    command(compose(plan) + ["exec", "-T", "sb-trino", "sh", "-c", shell], env=env, timeout=15, log=log)


def run_host(args):
    plan, folder = load_plan(args.plan, check_code=not args.cleanup)
    env = environment(plan, folder)
    if args.check:
        images = host_preflight(plan, folder, env)
        write_json(folder / "preflight.json", {"status": "passed", "read_only": True,
                                               "mock_image": mock_image(plan), "images": images})
        print("SANDBOX_CONFIG_CHECK=PASS (no services started)")
        return
    if args.cleanup:
        cleanup_host(plan, folder, env)
        return
    report_path = folder / "report.json"
    if report_path.exists():
        raise RuntimeError("Attempt already used; preserve evidence, do not rerun unchanged")
    images = host_preflight(plan, folder, env)
    report = {"status": "running", "project": plan["project"], "images": images,
              "application_services_changed": False, "cleanup": "not_requested"}
    write_json(report_path, report)
    try:
        command(compose(plan) + ["up", "-d", "--no-build", "--pull", "never"], env=env,
                timeout=180, log=folder / "startup.log")
        containers = owned_containers(plan)
        if {c["Config"]["Labels"]["com.docker.compose.service"] for c in containers} != services_for(plan):
            raise RuntimeError("Sandbox service set incomplete")
        report["containers"] = {c["Config"]["Labels"]["com.docker.compose.service"]: c["Id"] for c in containers}
        write_json(report_path, report)
        wait_runner(plan, folder, env)
        catalog_store_preflight(plan, env, log=folder / "catalog-store-preflight.log")
        report["catalog_store_writable"] = True
        write_json(report_path, report)
        for stage, timeout in (("init", 300), ("workload", 1800), ("audit", 120)):
            command(compose(plan) + ["exec", "-T", "sb-runner", "python", "/sandbox-tool.py", "--inside", stage],
                    env=env, timeout=timeout, log=folder / (stage + ".log"))
            if stage == "init":
                command(compose(plan) + ["exec", "-T", "sb-worker", "python", "/runtime/preflight.py"],
                        env=env, timeout=60, log=folder / "worker-preflight.log")
        if code_fingerprints() != plan["code_sha256"]:
            raise RuntimeError("Source changed during sandbox acceptance")
        report.update(status="passed", acceptance=json.loads((folder / "acceptance.json").read_text()),
                      audit=json.loads((folder / "audit.json").read_text()))
    except Exception as exc:
        report.update(status="stopped", error_type=type(exc).__name__, error=str(exc),
                      decision="STOP_PRESERVE_EVIDENCE_NO_AUTORETRY")
        # Audit production state even if a business stage failed, without hiding failure.
        try:
            command(compose(plan) + ["exec", "-T", "sb-runner", "python", "/sandbox-tool.py", "--inside", "audit"],
                    env=env, timeout=120, log=folder / "audit-after-stop.log")
        except Exception:
            report["audit_after_stop"] = "UNKNOWN; see retained logs"
        raise
    finally:
        write_json(report_path, report)
        print("UNIVERSAL_SANDBOX_REPORT=" + str(report_path))


def cleanup_host(plan, folder, env):
    containers = owned_containers(plan)
    if any(json.loads(p.read_text()).get("status") in ("queued", "running")
           for p in (folder / "jobs").glob("*/status.json")):
        raise RuntimeError("Worker jobs still active; no cleanup")
    db = folder / "airflow/airflow.db"
    if db.exists():
        with sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True) as connection:
            has_runs = connection.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='dag_run'").fetchone()
            if has_runs and connection.execute("SELECT count(*) FROM dag_run WHERE state IN ('queued','running')").fetchone()[0]:
                raise RuntimeError("Sandbox DAG run still active; no cleanup")
    command(compose(plan) + ["down", "--timeout", "30"], env=env, timeout=120,
            log=folder / "cleanup.log")
    if owned_containers(plan):
        raise RuntimeError("Sandbox containers remain")
    write_json(folder / "cleanup.json", {"status": "passed", "container_ids": [c["Id"] for c in containers],
        "bucket_retained": plan["bucket"], "artifacts_retained": True, "volumes_deleted": False})
    print("SANDBOX_CLEANUP=PASS; dedicated bucket and evidence retained")


def inside_environment():
    plan = json.loads(Path("/sandbox/plan.json").read_text())
    project, bucket = identities(plan["tag"])
    required = {"SANDBOX_TAG": plan["tag"], "SANDBOX_PROJECT": project,
        "S3_BUCKET_NAME": bucket, "S3_ENDPOINT": plan["s3_endpoint"],
        "NESSIE_API_URL": "http://sb-nessie:19120/api/v1", "GOLD_TARGET_REF": "main",
        "TRINO_HTTP_URL": "http://sb-trino:8080", "DBT_GOLD_WORKER_URL": "http://sb-worker:8080",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "sqlite:////sandbox/airflow/airflow.db",
        "PG_HOST": "sb-postgres" if plan.get("suite") == "files" else "sandbox-postgres-disabled"}
    if plan.get("suite") == "files":
        required.update(PG_DATABASE="sandbox_files", PG_USER="sandbox",
                        UNIVERSAL_SUPERSET_MODE="metadata_only", SUPERSET_URL="http://sandbox-superset-disabled:8088")
    if any(os.environ.get(k) != v for k, v in required.items()):
        raise RuntimeError("Sandbox environment closure failed; no workload allowed")
    if bucket == plan["production_bucket"]:
        raise RuntimeError("Sandbox bucket equals application bucket")
    for relative, digest in plan["code_sha256"].items():
        if relative.startswith("lakehouse/spark/"):
            path = Path("/opt/airflow/spark") / relative.removeprefix("lakehouse/spark/")
        elif relative.startswith("lakehouse/dags/"):
            path = Path("/opt/airflow/dags") / relative.removeprefix("lakehouse/dags/")
        elif relative == "scripts/verify_universal_api_sandbox.py":
            path = Path("/sandbox-tool.py")
        else:
            continue
        if sha(path) != digest:
            raise RuntimeError("Sandbox source fingerprint drift")
    return plan


def storage():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"], aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1", config=Config(s3={"addressing_style": "path"},
        connect_timeout=10, read_timeout=30, retries={"max_attempts": 0}))


def production_state(plan):
    import requests
    response = requests.get(plan["production_nessie_url"].rstrip("/") + "/trees/tree/main", timeout=15)
    response.raise_for_status()
    return {"nessie_main": response.json()["hash"],
            "checkpoint_sha256": checkpoint_hashes(plan["production_bucket"])}


def checkpoint_hashes(bucket):
    from botocore.exceptions import ClientError
    result = {}
    client = storage()
    for name in (*BASELINE_HASHES, "kpi_cusc"):
        dataset = "kpi.cusc" if name == "kpi_cusc" else "education."+name
        key = "metadata/api_ingestion_checkpoints/" + dataset + ".json"
        try:
            raw = client.get_object(Bucket=bucket, Key=key)["Body"].read()
            digest = hashlib.sha256(raw).hexdigest()
        except ClientError as exc:
            if str(exc.response.get("Error", {}).get("Code")) not in ("NoSuchKey", "404", "NotFound"):
                raise
            digest = None
        result[name] = digest
    return result


def wait_ready():
    import requests
    deadline = time.monotonic() + 180
    while True:
        try:
            for url in ("http://sb-nessie:19120/api/v1/config", "http://sb-worker:8080/health",
                        "http://sb-mock:8000/health"):
                requests.get(url, timeout=5).raise_for_status()
            response = requests.get("http://sb-trino:8080/v1/info", timeout=5)
            response.raise_for_status()
            info = response.json()
            if not info.get("starting") and info.get("nodeVersion", {}).get("version") == "435":
                return
        except (requests.RequestException, ValueError):
            pass
        if time.monotonic() >= deadline:
            raise RuntimeError("Sandbox services not ready; stop without workload")
        time.sleep(2)


def initialize(plan):
    import requests
    from botocore.exceptions import ClientError
    wait_ready()
    if plan.get("suite") == "files":
        import psycopg2
        deadline = time.monotonic() + 60
        while True:
            try:
                connection = psycopg2.connect(host="sb-postgres", port=5432, dbname="sandbox_files",
                    user="sandbox", password=os.environ["PG_PASSWORD"], connect_timeout=5)
                break
            except psycopg2.OperationalError:
                if time.monotonic() > deadline:
                    raise RuntimeError("Private C2 PostgreSQL not ready") from None
                time.sleep(2)
        with connection:
            with connection.cursor() as cursor:
                cursor.execute("CREATE TABLE IF NOT EXISTS upload_history (id SERIAL PRIMARY KEY, dag_run_id TEXT UNIQUE, metadata_info JSONB, pipeline_status TEXT)")
        connection.close()
    write_json("/sandbox/production-before.json", production_state(plan))
    client, bucket = storage(), plan["bucket"]
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as exc:
        if str(exc.response.get("Error", {}).get("Code")) not in ("NoSuchBucket", "404", "NotFound"):
            raise
    else:
        raise RuntimeError("Sandbox bucket already exists; no reuse or overwrite")
    client.create_bucket(Bucket=bucket)
    client.put_object(Bucket=bucket, Key="orchestration/sandbox-owner.json",
        Body=json.dumps({"project": plan["project"], "tag": plan["tag"]}).encode())
    for name in BASELINE_HASHES:
        url = "http://sb-mock:8000/api/v1/education/" + name.replace("_", "-")
        response = requests.get(url, params={"limit": 500},
            headers={"Authorization": "Bearer " + plan["mock_key"]}, timeout=15)
        response.raise_for_status()
        payload = response.json()
        if (payload["dataset"] != "education." + name
                or len(payload["data"]) != plan["fixture_rows"][name]
                or payload["pagination"]["has_more"]):
            raise RuntimeError("Mock fixture/runtime contract mismatch")
    if plan.get("api_kpi"):
        response = requests.get("http://sb-mock:8000/api/v1/kpi/cusc", params={"limit":500},
            headers={"Authorization":"Bearer "+plan["mock_key"]}, timeout=15)
        response.raise_for_status()
        payload = response.json()
        expected_records = json.loads(Path("/sandbox/fixtures/kpi_cusc.json").read_text())["data"]
        if (payload.get("dataset") != "kpi.cusc" or payload.get("schema_version") != "1.0-demo"
                or payload["pagination"]["has_more"] or sorted(payload["data"], key=lambda r:r["record_id"]) != sorted(expected_records, key=lambda r:r["record_id"])):
            raise RuntimeError("KPI Mock image/fixture mismatch; build the reviewed Mock image first")
    from spark_bronze_to_silver import get_spark_session
    spark = get_spark_session()
    try:
        actual = spark.conf.get("spark.sql.catalog.lakehouse.warehouse")
        if actual != "s3a://" + bucket + "/iceberg-warehouse":
            raise RuntimeError("Spark warehouse escaped sandbox bucket")
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
    finally:
        spark.stop()
    # Local SQLite only, verified by inside_environment before this command.
    subprocess.run(["airflow", "db", "migrate"], check=True, timeout=90)
    write_json("/sandbox/initialization.json", {"status": "passed", "bucket": bucket,
        "metadata_db": "isolated_sqlite", "gold_namespace_initialized": True})


def compare_frames(expected, actual, keys, ignore_columns=("_gold_updated_at",)):
    if [(f.name, f.dataType.simpleString()) for f in expected.schema.fields] != [
            (f.name, f.dataType.simpleString()) for f in actual.schema.fields]:
        raise RuntimeError("Parity schema/order/type mismatch")
    def index(frame):
        rows = frame.limit(101).collect()
        if len(rows) > 100:
            raise RuntimeError("Parity exceeded bounded fixture size")
        result = {}
        for row in rows:
            value = row.asDict()
            key = tuple(value[k] for k in keys)
            if key in result:
                raise RuntimeError("Parity duplicate business key")
            result[key] = value
        return result
    left, right = index(expected), index(actual)
    if set(left) != set(right):
        raise RuntimeError("Parity row/key mismatch")
    for key, row in left.items():
        for column, value in row.items():
            if column in ignore_columns:
                continue
            other = right[key][column]
            if value is None or other is None:
                equal = value is None and other is None
            elif isinstance(value, float) or isinstance(other, float):
                equal = math.isclose(value, other, rel_tol=1e-12, abs_tol=1e-9)
            else:
                equal = value == other
            if not equal:
                raise RuntimeError("Parity value mismatch: " + column)
    return {"passed": True, "rows": len(left),
            "compared_columns": len(set(expected.columns) - set(ignore_columns)),
            "ignored_generated_values": [c for c in ignore_columns if c in expected.columns]}


def mart_reference(fact):
    from pyspark.sql import functions as F
    sums = ["so_luot_hoc_phan_dat", "tong_luot_hoc_phan", "tong_diem_gpa",
            "so_sinh_vien_tinh_gpa", "so_sinh_vien_dung_tien_do", "so_sinh_vien_danh_gia_tien_do"]
    totals = fact.groupBy("nam_hoc", "hoc_ky").agg(
        F.countDistinct("ma_chuong_trinh").alias("so_chuong_trinh"), *[F.sum(c).alias(c) for c in sums])
    def rate(n, d, scale):
        return F.when(F.col(d) > 0, F.col(n).cast("double") * F.lit(scale) / F.col(d).cast("double"))
    return totals.select("nam_hoc", "hoc_ky", "so_chuong_trinh", *sums[:2],
        rate(sums[0], sums[1], 100.).alias("ty_le_qua_hoc_phan"), *sums[2:4],
        rate(sums[2], sums[3], 1.).alias("gpa_trung_binh"), *sums[4:],
        rate(sums[4], sums[5], 100.).alias("ty_le_dung_tien_do"),
        F.current_timestamp().alias("_gold_updated_at"))


def parity(plan, name):
    from pyspark.sql import functions as F
    from spark_bronze_to_silver import get_spark_session
    path = Path("/sandbox/baseline/spark_" + name + "_to_gold.py")
    if sha(path) != BASELINE_HASHES[name]:
        raise RuntimeError("Independent reference changed")
    spec = importlib.util.spec_from_file_location("sandbox_reference_" + name, path)
    baseline = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(baseline)
    spark = get_spark_session()
    try:
        source = spark.table("lakehouse.silver." + name)
        if source.count() != plan["fixture_rows"][name]:
            raise RuntimeError("Unexpected Silver fixture size")
        config_module = __import__("api_dataset_registry", fromlist=["get_dataset_config"])
        config = config_module.get_dataset_config("education." + name)
        if spark.table(config.quarantine_table).count() != 0:
            raise RuntimeError("Valid sandbox fixture produced quarantine rows")
        if name == "learning_outcomes":
            expected = baseline.transform_learning_outcomes_gold(source.filter(F.col("da_xoa") == F.lit(False)))
            result = {"fact": compare_frames(expected, spark.table("lakehouse.gold.learning_outcomes_metrics"),
                        ["ma_chuong_trinh", "nam_bat_dau", "hoc_ky"])}
            result["mart"] = compare_frames(mart_reference(expected),
                spark.table("lakehouse.gold.learning_outcomes_by_period"), ["nam_hoc", "hoc_ky"])
        else:
            expected = baseline.transform_teaching_progress_gold(source)
            result = {"fact": compare_frames(expected, spark.table("lakehouse.gold.teaching_progress_metrics"),
                        ["ma_lop_hoc_phan", "nam_hoc", "hoc_ky"])}
        return result
    finally:
        spark.stop()



def kpi_api_parity(plan):
    import sys
    sys.path.insert(0, "/opt/airflow/spark/tests")
    from kpi_forecast_reference import forecast
    from spark_bronze_to_silver import get_spark_session
    spec = importlib.util.spec_from_file_location("api_kpi_golden_reference", "/sandbox/baseline/kpi-reference.py")
    oracle = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(oracle)
    fixture = oracle.read_fixture(Path("/sandbox/fixtures/kpi-golden.json"))
    api_rows = json.loads(Path("/sandbox/fixtures/kpi_cusc.json").read_text())["data"]
    spark = get_spark_session()
    try:
        source = [r.asDict() for r in spark.table("lakehouse.silver.kpi_cusc_master").limit(101).collect()]
        if len(source) != len(api_rows) or {r["ma_ban_ghi"] for r in source} != {r["record_id"] for r in api_rows}:
            raise RuntimeError("KPI API Silver identity/count mismatch")
        fields = [k for k in api_rows[0] if k not in ("record_id", "updated_at", "is_deleted")]
        oracle.assert_records(source, [{k:r[k] for k in fields} for r in api_rows], ("ma_chi_tieu","quy_danh_gia"), "API Silver")
        if any(r["_dataset"] != "kpi.cusc" or r["da_xoa"] is not False or not r["_batch_id"] for r in source):
            raise RuntimeError("API KPI Silver lineage/delete mismatch")
        expected = oracle.expected_fixture_tables(fixture)
        expected["kpi_chi_tiet_dashboard"] = [{k:r[k] for k in fields} for r in api_rows]
        # Detail intentionally omits registration numeric and source control fields.
        for row in expected["kpi_chi_tiet_dashboard"]:
            row.pop("muc_dang_ky_numeric",None)
        expected["kpi_du_doan_tuong_lai"] = forecast(api_rows)
        result = {}
        for name, golden in expected.items():
            actual = [r.asDict() for r in spark.table("lakehouse.gold."+name).limit(101).collect()]
            if len(actual) != len(golden):raise RuntimeError("API KPI output count mismatch: "+name)
            keys = ("quy_danh_gia","nhom_don_vi") if name == "kpi_tong_hop_don_vi" else (
                ("ma_chi_tieu","quy_danh_gia") if name in ("kpi_chi_tiet_dashboard","kpi_so_sanh_ky") else ("ma_chi_tieu",))
            oracle.assert_records(actual,golden,keys,name)
            for row in actual:
                if any(value is None for column,value in row.items() if column.startswith("thoi_gian_") or column == "_gold_generated_at"):
                    raise RuntimeError("Missing generated KPI timestamp")
            result[name] = {"status":"PASS","rows":len(actual),"reference":"independent persisted golden/chronological WMA"}
        return result
    finally:
        spark.stop()

def run_workload(plan):
    import pendulum
    import requests
    from airflow.utils.session import create_session
    from api_dataset_registry import get_dataset_config
    from dbt_gold_contract import identity
    from dbt_gold_runtime import head, load, worker_result
    owner = json.loads(storage().get_object(Bucket=plan["bucket"],
        Key="orchestration/sandbox-owner.json")["Body"].read())
    if owner != {"project": plan["project"], "tag": plan["tag"]}:
        raise RuntimeError("Sandbox bucket ownership marker mismatch")
    if json.loads(Path("/sandbox/initialization.json").read_text()).get("status") != "passed":
        raise RuntimeError("Sandbox initialization is incomplete")
    spec = importlib.util.spec_from_file_location("sandbox_universal", "/opt/airflow/dags/universal_lakehouse_pipeline.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    report = {"status": "running", "cases": [], "parity": {}, "no_live_ui_cutover": True}
    write_json("/sandbox/acceptance.json", report)
    for no_change in (False, True):
        before_hash, before_jobs = head("main"), sorted(p.name for p in Path("/sandbox/jobs").iterdir())
        before_checkpoints = checkpoint_hashes(plan["bucket"])
        for name in (*BASELINE_HASHES, *(("kpi_cusc",) if plan.get("api_kpi") else ())):
            config = get_dataset_config("kpi.cusc" if name == "kpi_cusc" else "education." + name)
            conf = {"input_type": "registered_api", "dataset_id": config.dataset,
                    "source_api_url": "http://sb-mock:8000" + config.source_api_path,
                    "source_api_key": plan["mock_key"]}
            run = module.dag.test(execution_date=pendulum.now("UTC"), run_conf=conf)
            with create_session() as session:
                instances = {t.task_id: t for t in run.get_task_instances(session=session)}
                states = {name: ti.state for name, ti in instances.items()}
                dashboard = instances['auto_provision_superset'].xcom_pull(
                    task_ids='auto_provision_superset', key='return_value', session=session)
            if run.state != "success":
                raise RuntimeError("Sandbox DAG failed; do not retry automatically")
            shared = ["ai_semantic_profiler", "branch_router", "join_and_smoke_test", "auto_provision_superset"]
            required = shared + ["api_flow.api_preflight",
                "api_flow.ingest_bronze", "api_flow.check_ingestion_result", "api_flow.complete"]
            if not no_change:
                required += ["api_flow." + module.api_task_id(c) for c in module.API_COMMANDS[2:]]
            else:
                required.append("api_flow.no_change")
                if any(states.get("api_flow." + module.api_task_id(c)) != "skipped" for c in module.API_COMMANDS[2:]):
                    raise RuntimeError("NO_CHANGE executed transformation/publication")
            if any(states.get(task) != "success" for task in required):
                raise RuntimeError("Required sandbox DAG task did not succeed")
            if (not isinstance(dashboard, dict) or dashboard.get('dashboard_action') != ('NOT_CONFIGURED' if name == 'kpi_cusc' else 'USE_EXISTING')
                    or dashboard.get('imported') is not False or dashboard.get('dataset_id') != config.dataset
                    or dashboard.get('status') != ('NO_CHANGE' if no_change else 'UPDATED')):
                raise RuntimeError('Shared API dashboard result mismatch')
            if any(states.get(task) != "skipped" for task in states if not task.startswith("api_flow.")
                   and task not in shared):
                raise RuntimeError("API request executed another Universal branch")
            case = {"dataset": config.dataset, "run_id": run.run_id, "no_change": no_change,
                    "tasks": states, "dashboard": dashboard}
            if not no_change:
                scoped = module.UNIVERSAL_DAG_ID + "::" + run.run_id
                state = load(config, scoped, kpi_mode="api_sandbox") if name == "kpi_cusc" else load(config, scoped)
                receipt = worker_result(state)
                expected_tests = 6 if name == "kpi_cusc" else 13 if name == "learning_outcomes" else 15
                if state["phase"] != "published" or receipt["result_summary"]["tests"] != expected_tests:
                    raise RuntimeError("Gold output/test contract incomplete")
                case.update(job=identity(config.dataset, scoped)[0], result_summary=receipt["result_summary"],
                            artifact_sha256=receipt["artifact_sha256"])
                report["parity"][name] = kpi_api_parity(plan) if name == "kpi_cusc" else parity(plan, name)
            report["cases"].append(case)
            write_json("/sandbox/acceptance.json", report)
        if no_change and (head("main") != before_hash
                or sorted(p.name for p in Path("/sandbox/jobs").iterdir()) != before_jobs
                or checkpoint_hashes(plan["bucket"]) != before_checkpoints):
            raise RuntimeError("NO_CHANGE altered sandbox catalog or submitted another worker job")
    report.update(status="passed", no_change_no_new_build_or_commit=True, no_change_checkpoint_unchanged=True)
    write_json("/sandbox/acceptance.json", report)


def file_fixtures(plan):
    """Bounded inputs generated locally; upload each case only just before its run."""
    import csv
    from docx import Document
    import pyarrow as pa
    import pyarrow.parquet as pq
    folder = Path('/sandbox/file-fixtures')
    folder.mkdir(exist_ok=True)
    cases = []
    docs = []
    for quarter, values in ((1, (80, 50)), (2, (100, 75))):
        doc = Document()
        doc.add_paragraph('Q%d/2026' % quarter)
        table = doc.add_table(rows=1, cols=8)
        headers = ['MA', 'MỤC TIÊU', 'DINH KY', 'DANG KY', 'MUC DAT', 'KET QUA', 'NGUYEN NHAN', 'HANH DONG']
        for cell, value in zip(table.rows[0].cells, headers):
            cell.text = value
        for index, value in enumerate(values, 1):
            row = ['DT-%02d' % index, 'Chi tieu %d' % index, 'Quy', '100', str(value),
                   'ĐẠT' if quarter == 2 or index == 1 else 'KHÔNG ĐẠT', '', '']
            for cell, text in zip(table.add_row().cells, row):
                cell.text = text
        path = folder / ('kpi_cusc_q%d.docx' % quarter)
        doc.save(path)
        docs.append(('staging/' + path.name, path))
    cases.append({'name': 'kpi', 'objects': docs, 'conf': {'input_path': docs[0][0]},
                  'branch': 'kpi_flow.ingest_bronze'})
    for name in ('generic', 'silver_only'):
        path = folder / ('c2_' + name + '.csv')
        with path.open('w', newline='', encoding='utf-8') as handle:
            writer = csv.writer(handle)
            writer.writerow(['student_id', 'faculty', 'amount', 'updated_at'])
            writer.writerows([['S%d' % n, 'IT' if n < 3 else 'Business', n * 10,
                               '2026-01-01T00:00:00Z'] for n in range(1, 5)])
        conf = {'input_path': 'staging/' + path.name}
        if name == 'silver_only':
            conf['gold_mode'] = 'silver_only'
        cases.append({'name': name, 'objects': [(conf['input_path'], path)], 'conf': conf,
                      'branch': 'generic_flow.process_dynamic_silver_gold'})
    entities = {
        'lop_hoc_phan': [{'ma_lop_hp': 'HP1', 'ma_don_vi': 'U1', 'ten_mon_hoc': 'SQL'},
                        {'ma_lop_hp': 'HP2', 'ma_don_vi': 'U2', 'ten_mon_hoc': 'Python'}],
        'diem_danh_lop_hp': [{'attendance_id': 'A%d' % n, 'ma_lop_hp': 'HP1' if n < 3 else 'HP2',
                             'ty_le_hien_dien': float(v)} for n, v in enumerate((80, 100, 60, 80), 1)],
        'dm_don_vi_dao_tao': [{'ma_don_vi': 'U1', 'ten_don_vi': 'IT'},
                              {'ma_don_vi': 'U2', 'ten_don_vi': 'Business'}]}
    objects = []
    for entity, rows in entities.items():
        path = folder / (entity + '.parquet')
        pq.write_table(pa.Table.from_pylist(rows), path)
        objects.append(('staging/c2_relational/' + entity + '/year=2026/part_0.parquet', path))
    cases.insert(2, {'name': 'relational', 'objects': objects, 'conf': {
        'input_path': objects[0][0], 'context_id': 'c2_relational', 'airbyte_job_id': 'sandbox_' + plan['tag']},
        'branch': 'relational_flow.process_relational_context'})
    return cases


def run_file_workload(plan):
    """Real DAG tasks, private catalog/DB; deterministic AI and no Superset import."""
    import pendulum
    import zipfile
    from unittest.mock import patch
    from airflow.models.dagrun import DagRun
    from airflow.utils.types import DagRunType
    from airflow.utils.session import create_session
    from ai_dataset_router import RoutingDecision, profile_with_rule_fallback
    from spark_bronze_to_silver import get_spark_session
    from db_utils import get_db_connection
    import superset_dynamic_provisioner as provisioner
    owner = json.loads(storage().get_object(Bucket=plan['bucket'],
        Key='orchestration/sandbox-owner.json')['Body'].read())
    if owner != {'project': plan['project'], 'tag': plan['tag']}:
        raise RuntimeError('Sandbox bucket ownership mismatch')
    if json.loads(Path('/sandbox/initialization.json').read_text()).get('status') != 'passed':
        raise RuntimeError('Initialization incomplete')
    spec = importlib.util.spec_from_file_location('sandbox_universal_files',
        '/opt/airflow/dags/universal_lakehouse_pipeline.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    report = {'status': 'running', 'suite': 'files', 'cases': [],
              'reference_commit': plan['file_baseline_commit'],
              'ai_mode': 'deterministic_rule_fallback', 'superset': 'metadata_package_only',
              'dashboard_import_and_ui': 'NOT_TESTED', 'reference_scope': 'baseline functions, sandbox Spark session'}
    write_json('/sandbox/acceptance.json', report)
    jobs = sorted(p.name for p in Path('/sandbox/jobs').iterdir())

    def reference(name):
        path = Path('/sandbox/baseline') / name
        if sha(path) != plan['file_baseline_sha256'][name]:
            raise RuntimeError('Baseline source fingerprint mismatch')
        spec = importlib.util.spec_from_file_location('c2_reference_' + path.stem, path)
        result = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(result)
        return result

    def columns(table_name, schema='gold'):
        import urllib.request
        if schema != 'gold' or not re.fullmatch('[A-Za-z_][A-Za-z0-9_]*', table_name):
            raise RuntimeError('Unsafe sandbox dashboard schema lookup')
        headers = {'X-Trino-User': 'sandbox', 'X-Trino-Catalog': 'lakehouse'}
        request = urllib.request.Request('http://sb-trino:8080/v1/statement',
            data=('DESCRIBE lakehouse.gold.' + table_name).encode(), headers=headers, method='POST')
        result = []
        for _ in range(10000):
            with urllib.request.urlopen(request, timeout=30) as response:
                payload = json.loads(response.read())
            if payload.get('error'):
                raise RuntimeError('Sandbox schema lookup failed')
            result.extend(r[0].lower() for r in payload.get('data', []))
            if not payload.get('nextUri'):
                if not result:
                    raise RuntimeError('Sandbox schema lookup returned no columns')
                return result
            from urllib.parse import urlsplit
            target = urlsplit(payload['nextUri'])
            if target.hostname != 'sb-trino' or target.port != 8080:
                raise RuntimeError('Sandbox Trino nextUri escaped coordinator')
            request = urllib.request.Request(payload['nextUri'], headers=headers)
        raise RuntimeError('Sandbox schema lookup exceeded page limit')

    ignored = ('_gold_updated_at', '_gold_generated_at', '_context_ingested_at', 'thoi_gian_dong_goi_gold',
               'thoi_gian_cap_nhat', 'thoi_gian_du_doan')
    for case in file_fixtures(plan):
        for key, path in case['objects']:
            storage().upload_file(str(path), plan['bucket'], key)
        date = pendulum.now('UTC')
        run_id = DagRun.generate_run_id(DagRunType.MANUAL, date)
        with get_db_connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute("INSERT INTO upload_history(dag_run_id, metadata_info, pipeline_status) VALUES (%s, %s, %s)",
                               (run_id, '{}', 'running'))
        with patch('ai_dataset_router.profile_with_gemini', side_effect=lambda cols, rows, name:
                   profile_with_rule_fallback(cols, rows, suggested_name=name)), \
                patch.object(provisioner, 'get_trino_columns', side_effect=columns), \
                patch.object(provisioner, 'import_into_superset_api', side_effect=AssertionError('Live import prohibited')) as api, \
                patch.object(provisioner, 'import_into_superset_container_cli', side_effect=AssertionError('CLI import prohibited')) as cli:
            run = module.dag.test(execution_date=date, run_conf=case['conf'])
            api.assert_not_called()
            cli.assert_not_called()
        with create_session() as session:
            tis = {t.task_id: t for t in run.get_task_instances(session=session)}
            states = {name: ti.state for name, ti in tis.items()}
            def pull(task, key):
                return tis[task].xcom_pull(task_ids=task, key=key, session=session)
            selected = pull('branch_router', 'return_value')
            decision_path = pull('ai_semantic_profiler', 'decision_file')
            input_path = pull('ai_semantic_profiler', 'input_path')
            manifest_path = pull('ai_semantic_profiler', 'context_manifest')
            dashboard = pull('auto_provision_superset', 'return_value')
        required = ['ai_semantic_profiler', 'branch_router',
                    'join_and_smoke_test', 'auto_provision_superset', case['branch']]
        if case['name'] == 'kpi':
            required += ['kpi_flow.' + n for n in ('bronze_to_silver', 'dbt_prepare_gold', 'dbt_process_gold', 'dbt_validate_gold', 'dbt_publish_gold')]
        if run.state != 'success' or selected != case['branch'] or any(states.get(t) != 'success' for t in required):
            raise RuntimeError('Required file DAG branch/task did not succeed: ' + case['name'])
        active_prefix = case['branch'].split('.')[0] + '.'
        if any(state != 'skipped' for name, state in states.items()
               if name.startswith(('api_flow.', 'kpi_flow.', 'generic_flow.', 'relational_flow.'))
               and not name.startswith(active_prefix)):
            raise RuntimeError('An inactive branch was executed')
        decision = RoutingDecision(**json.loads(Path(decision_path).read_text(encoding='utf-8')))
        entry = {'name': case['name'], 'run_id': run.run_id, 'tasks': states, 'parity': {},
                 'fixtures': [{'key': k, 'sha256': sha(p)} for k, p in case['objects']]}
        jobs_after = sorted(p.name for p in Path('/sandbox/jobs').iterdir())
        new_jobs = set(jobs_after) - set(jobs)
        if case['name'] == 'kpi':
            from dbt_gold_contract import identity
            expected_job = identity('kpi.cusc', module.UNIVERSAL_DAG_ID + '::' + run.run_id)[0]
            if new_jobs != {expected_job}:
                raise RuntimeError('KPI must submit exactly its own dbt job')
        elif new_jobs:
            raise RuntimeError('Non-KPI file branch submitted a dbt job')
        jobs = jobs_after
        spark = get_spark_session()
        try:
            silver = spark.table(decision.target_silver_table)
            expected_rows = 2 if case['name'] == 'relational' else 4
            if silver.count() != expected_rows:
                raise RuntimeError('Unexpected Silver fixture count: ' + case['name'])
            if case['name'] == 'silver_only':
                receipt = json.loads(Path(decision_path + '.result.json').read_text())
                if (receipt.get('gold_materialized') is not False or receipt.get('gold_table') is not None
                        or spark.catalog.tableExists(decision.target_gold_table)
                        or dashboard.get('status') != 'NOT_APPLICABLE'):
                    raise RuntimeError('Silver-only unexpectedly produced Gold/dashboard')
                values = {r['student_id']: float(r['amount']) for r in silver.collect()}
                if values != {'S1': 10., 'S2': 20., 'S3': 30., 'S4': 40.}:
                    raise RuntimeError('Silver-only values changed')
                entry['silver_only'] = {'rows': 4, 'values_match': True, 'gold_absent': True}
            else:
                package = Path(dashboard.get('zip_path', ''))
                if dashboard.get('imported') is not False or not package.is_file():
                    raise RuntimeError('Dashboard metadata package missing or live import detected')
                with zipfile.ZipFile(package) as archive:
                    if archive.testzip() is not None or not archive.namelist():
                        raise RuntimeError('Invalid dashboard package')
                entry['dashboard_package_sha256'] = sha(package)
                if case['name'] == 'kpi':
                    tables = {'kpi_tong_hop_don_vi': ['quy_danh_gia', 'nhom_don_vi'],
                              'kpi_chi_tiet_dashboard': ['ma_chi_tieu', 'quy_danh_gia'],
                              'kpi_so_sanh_ky': ['ma_chi_tieu', 'quy_danh_gia'],
                              'dm_chi_tieu': ['ma_chi_tieu'],
                              'kpi_du_doan_tuong_lai': ['ma_chi_tieu', 'quy_hien_tai']}
                else:
                    tables = {decision.target_gold_table.split('.')[-1]: None}
                actual = {}
                for table in tables:
                    frame = spark.table('lakehouse.gold.' + table)
                    rows = frame.limit(101).collect()
                    if not rows or len(rows) > 100:
                        raise RuntimeError('Gold fixture empty/unbounded')
                    actual[table] = spark.createDataFrame(rows, frame.schema)
                if case['name'] == 'kpi':
                    summary = {r['quy_danh_gia']: (r['tong_chi_tieu_danh_gia'], float(r['sum_muc_dat_numeric']),
                               r['so_chi_tieu_dat'], float(r['ty_le_hoan_thanh_phan_tram']))
                               for r in actual['kpi_tong_hop_don_vi'].collect()}
                    if summary != {'Q1/2026': (2, 130., 1, 50.), 'Q2/2026': (2, 175., 2, 100.)}:
                        raise RuntimeError('KPI hand-calculated count/sum mismatch')
                    # Materialize the bounded source before baseline branch changes.
                    import sys
                    sys.path.insert(0, '/opt/airflow/spark/tests')
                    from kpi_forecast_reference import forecast
                    forecast_expected = forecast([r.asDict() for r in silver.collect()])
                    forecast_actual = {r['ma_chi_tieu']: r.asDict() for r in actual['kpi_du_doan_tuong_lai'].collect()}
                    if set(forecast_actual) != {r['ma_chi_tieu'] for r in forecast_expected}:
                        raise RuntimeError('Forecast key mismatch')
                    import math
                    for row in forecast_expected:
                        for column, value in row.items():
                            observed = forecast_actual[row['ma_chi_tieu']][column]
                            if not (math.isclose(observed, value, abs_tol=1e-9, rel_tol=1e-12)
                                    if isinstance(value, (int, float)) and observed is not None else observed == value):
                                raise RuntimeError('Chronological forecast mismatch: ' + column)
                    entry['parity']['kpi_du_doan_tuong_lai'] = {'status': 'PASS', 'rows': len(forecast_expected),
                        'reference': 'chronological Decimal WMA; legacy string order intentionally excluded'}
                    if not reference('spark_silver_to_gold.py').run_silver_to_gold(spark):
                        raise RuntimeError('Baseline KPI reference failed')
                elif case['name'] == 'generic':
                    frame = next(iter(actual.values()))
                    if sum(float(r['sum_amount']) for r in frame.collect()) != 100.:
                        raise RuntimeError('Generic hand-calculated sum mismatch')
                    reference('spark_generic_dynamic_processor.py').process_generic_dataset(
                        spark, input_path, decision, run_id='reference_' + plan['tag'])
                else:
                    frame = next(iter(actual.values()))
                    metric = 'diem_danh_lop_hp__avg__ty_le_hien_dien'
                    values = {r['ma_lop_hp']: float(r[metric]) for r in frame.collect()}
                    if values != {'HP1': 90., 'HP2': 70.}:
                        raise RuntimeError('Relational hand-calculated JOIN/average mismatch')
                    # Smoke archives source objects. Restore only this bounded fixture
                    # in the private bucket for the reference functions to read.
                    for key, path in case['objects']:
                        storage().upload_file(str(path), plan['bucket'], key)
                    manifest = json.loads(Path(manifest_path).read_text())
                    reference('spark_relational_context_processor.py').process_relational_context(
                        spark, manifest, decision, decision_path, 'reference_' + plan['tag'])
                for table, keys in tables.items():
                    if case['name'] == 'kpi' and table == 'kpi_du_doan_tuong_lai':
                        continue
                    # Bounded full-row comparison avoids inventing a key for generated Generic aggregates.
                    frame = actual[table]
                    if keys is None:
                        keys = [c for c in frame.columns if c not in ignored]
                    entry['parity'][table] = compare_frames(spark.table('lakehouse.gold.' + table), frame, keys, ignored)
            entry['silver_rows'] = expected_rows
        finally:
            spark.stop()
        report['cases'].append(entry)
        write_json('/sandbox/acceptance.json', report)
    if sorted(p.name for p in Path('/sandbox/jobs').iterdir()) != jobs:
        raise RuntimeError('Unexpected late dbt worker job')
    report.update(status='passed', no_api_jobs=True, full_phase_c='PENDING_USER_REVIEW_AND_CLEANUP')
    write_json('/sandbox/acceptance.json', report)


def audit(plan):
    before = json.loads(Path("/sandbox/production-before.json").read_text())
    after = production_state(plan)
    write_json("/sandbox/audit.json", {"status": "passed" if before == after else "failed",
        "production_main_and_checkpoints_unchanged": before == after, "before": before, "after": after})
    if before != after:
        raise RuntimeError("Application catalog/checkpoint state changed; do not repair or overwrite")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--prepare", action="store_true")
    mode.add_argument("--check", action="store_true", help="Read-only Docker/config inventory")
    mode.add_argument("--run", action="store_true", help="Explicitly create sandbox and execute four small DAG runs")
    mode.add_argument("--cleanup", action="store_true", help="Remove owned containers/network only; retain bucket")
    mode.add_argument("--inside", choices=("init", "workload", "audit"), help=argparse.SUPPRESS)
    parser.add_argument("--plan", type=Path)
    parser.add_argument("--suite", choices=("api", "files"), default="api", help="Choose when preparing; a saved plan fixes the suite")
    parser.add_argument("--mock-image", default=DEFAULT_MOCK_IMAGE,
                        help="Existing local Mock API image when preparing; saved in the plan (no build/pull)")
    parser.add_argument("--network", default="lakehouse-network")
    parser.add_argument("--s3-endpoint", default="http://demo-ozone-s3g:9878")
    parser.add_argument("--production-nessie-url", default="http://demo-nessie:19120/api/v1")
    parser.add_argument("--production-bucket", default="university-lakehouse")
    args = parser.parse_args()
    if args.inside:
        plan = inside_environment()
        workload = run_file_workload if plan.get("suite") == "files" else run_workload
        {"init": initialize, "workload": workload, "audit": audit}[args.inside](plan)
    elif args.check or args.run or args.cleanup:
        if args.plan is None:
            parser.error("--plan is required for this action")
        run_host(args)
    else:
        prepare(args)


if __name__ == "__main__":
    main()
