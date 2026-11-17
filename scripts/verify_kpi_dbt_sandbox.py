"""K1 bounded parity on owned Nessie refs. Use --prepare to generate a plan without starting services.
No DAG, image build, production publication, object deletion or resource change.
"""
import argparse
import copy
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lakehouse/spark/tests"))
sys.path.insert(0, "/opt/airflow/spark/tests")
from kpi_forecast_reference import forecast
TABLES = ("kpi_tong_hop_don_vi", "kpi_chi_tiet_dashboard", "kpi_so_sanh_ky", "dm_chi_tieu")
FIXTURE = "tests/fixtures/kpi/cusc_q1_2026.json"
FIXTURES = {"pdf_q1_2026": FIXTURE,
            "multiperiod": "tests/fixtures/kpi/cusc_multiperiod_synthetic.json",
            "wma": "tests/fixtures/kpi/cusc_wma_forecast_synthetic.json"}
PASSED, FAILED, NOT_DUE = "ĐẠT", "KHÔNG ĐẠT", "CHƯA ĐẾN KỲ ĐÁNH GIÁ"
MULTIPERIOD_CASES = {"first_period", "positive_growth", "negative_growth", "unchanged",
                    "previous_zero", "current_null", "previous_null", "missing_quarter",
                    "year_transition", "rank_ties"}


def period_key(period):
    match = re.fullmatch(r"Q([1-4])/([0-9]{4})", period) if isinstance(period, str) else None
    if not match:
        raise ValueError("Invalid fixture quarter")
    quarter, year = map(int, match.groups())
    return year * 4 + quarter


def fixture_periods(data):
    return [data["period"]] if data["fixture_version"] == 1 else data["periods"]


def same_value(actual, expected):
    if expected is None or actual is None:
        return actual is expected
    if type(expected) is bool:
        return type(actual) is bool and actual == expected
    if type(expected) in (int, float):
        return (type(actual) in (int, float) and math.isfinite(actual)
                and math.isclose(actual, expected, abs_tol=1e-9, rel_tol=1e-12))
    return actual == expected


def assert_records(actual, expected, keys, label):
    def index(rows):
        result = {}
        for row in rows:
            key = tuple(row[name] for name in keys)
            if key in result:
                raise ValueError("Duplicate expected/actual key: " + label)
            result[key] = row
        return result
    left, right = index(actual), index(expected)
    if left.keys() != right.keys():
        raise ValueError("Expected/actual key set mismatch: " + label)
    for key, row in right.items():
        for column, value in row.items():
            if column not in left[key] or not same_value(left[key][column], value):
                raise ValueError("Expected/actual value mismatch: " + label + "/" + column + "/" + repr(key))


def derive_multiperiod_expectations(rows):
    """Small Decimal reference, independent of Spark/SQL; validates stored golden values."""
    def decimal(value):
        return Decimal(str(value)) if value is not None else Decimal(0)
    def rounded(value):
        return float(value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
    groups, indicators = {}, {}
    for row in rows:
        if row["ket_qua_he_thong"] != NOT_DUE:
            groups.setdefault((row["quy_danh_gia"], row["nhom_don_vi"]), []).append(row)
        indicators.setdefault(row["ma_chi_tieu"], []).append(row)
    summary = []
    for (quarter, unit), items in sorted(groups.items(), key=lambda item: (period_key(item[0][0]), item[0][1])):
        passed = sum(row["ket_qua_he_thong"] == PASSED for row in items)
        total = sum((decimal(row["muc_dat_numeric"]) for row in items), Decimal(0))
        summary.append(dict(quy_danh_gia=quarter, nhom_don_vi=unit,
            tong_chi_tieu_danh_gia=len(items), total_records=len(items), so_chi_tieu_dat=passed,
            so_chi_tieu_khong_dat=sum(row["ket_qua_he_thong"] == FAILED for row in items),
            ty_le_hoan_thanh_phan_tram=rounded(Decimal(passed) / len(items) * 100),
            sum_muc_dat_numeric=rounded(total), avg_muc_dat_numeric=rounded(total / len(items))))
    coverage = {name: [] for name in MULTIPERIOD_CASES}
    for row in summary:
        rate = decimal(row["ty_le_hoan_thanh_phan_tram"])
        rank = Decimal(sum(decimal(other["ty_le_hoan_thanh_phan_tram"]) > rate for other in summary)) / max(len(summary)-1, 1)
        healthy = rate >= 85
        risk = not healthy and rate >= 60
        status = "HEALTHY" if healthy else "AT_RISK" if risk else "CRITICAL"
        # Production Spark and Trino evaluate this expression as binary double.
        # Preserve its value before ROUND: 0.70 + 0.30*(11/12) is
        # 0.9749999999999999, not the exact Decimal 0.975.
        double_rank = float(rank)
        score = Decimal(str(0.05 + 0.15 * double_rank if healthy else (
            0.40 + 0.25 * double_rank if risk else 0.70 + 0.30 * double_rank)))
        row.update(target_value=100.0, target_achievement_pct=float(rate),
                   target_variance_amount=rounded(rate-100),
                   performance_tier="TIER_A" if rank <= Decimal("0.20") or rate >= 90 else (
                       "TIER_B" if rank <= Decimal("0.50") or rate >= 75 else "TIER_C"),
                   health_status=status, action_priority="LOW" if healthy else "MEDIUM" if risk else "HIGH",
                   risk_score=rounded(score), alert_flag=not healthy, aging_days=0,
                   recommended_action="Duy trì hiệu suất / Đề xuất vinh danh khen thưởng" if healthy else (
                       "Đôn đốc tiến độ / Cảnh báo nguy cơ chậm trễ" if risk else
                       "Cần can thiệp khẩn / Rà soát nguyên nhân không đạt chỉ tiêu"))
        if sum(decimal(other["ty_le_hoan_thanh_phan_tram"]) == rate for other in summary) > 1:
            coverage["rank_ties"].append([row["quy_danh_gia"], row["nhom_don_vi"]])
    comparison, dictionary = [], []
    for code, history in sorted(indicators.items()):
        history = sorted(history, key=lambda row: period_key(row["quy_danh_gia"]))
        previous = None
        for row in history:
            current = row["muc_dat_numeric"]
            before = previous["muc_dat_numeric"] if previous else None
            growth = (rounded((decimal(current)-decimal(before)) / decimal(before) * 100)
                      if current is not None and before is not None and before != 0 else None)
            result = dict(ma_chi_tieu=code, quy_danh_gia=row["quy_danh_gia"],
                          nhom_don_vi=row["nhom_don_vi"], muc_dat_numeric=current,
                          quy_danh_gia_ky_truoc=previous["quy_danh_gia"] if previous else None,
                          muc_dat_numeric_ky_truoc=before, tang_truong_phan_tram=growth)
            comparison.append(result)
            key = [code, row["quy_danh_gia"]]
            if previous is None: coverage["first_period"].append(key)
            if growth is not None:
                coverage["positive_growth" if growth > 0 else "negative_growth" if growth < 0 else "unchanged"].append(key)
            if previous and before == 0: coverage["previous_zero"].append(key)
            if current is None: coverage["current_null"].append(key)
            if previous and before is None: coverage["previous_null"].append(key)
            if previous:
                gap = period_key(row["quy_danh_gia"])-period_key(previous["quy_danh_gia"])
                if gap > 1: coverage["missing_quarter"].append(key)
                if (previous["quy_danh_gia"].startswith("Q4/") and row["quy_danh_gia"].startswith("Q1/")
                        and gap == 1): coverage["year_transition"].append(key)
            previous = row
        dictionary.append(dict(ma_chi_tieu=code, nhom_don_vi=history[0]["nhom_don_vi"],
            noi_dung_muc_tieu=history[0]["noi_dung_muc_tieu"],
            ky_dau_tien_xuat_hien=history[0]["quy_danh_gia"], ky_gan_nhat_cap_nhat=history[-1]["quy_danh_gia"],
            nguon_bang_chi_tiet="lakehouse.gold.kpi_chi_tiet_dashboard",
            nguon_bang_tong_hop="lakehouse.gold.kpi_tong_hop_don_vi",
            nguon_bang_so_sanh_ky="lakehouse.gold.kpi_so_sanh_ky", cot_khoa_join="ma_chi_tieu"))
    return summary, comparison, dictionary, coverage


def validate_multiperiod_fixture(data):
    if (data.get("dataset") != "kpi.cusc" or data.get("fixture_type") != "synthetic"
            or data.get("provenance", {}).get("kind") != "synthetic"
            or data.get("source_document") is not None):
        raise ValueError("Synthetic fixture must not claim PDF provenance")
    rows, expected, periods = data["rows"], data["expected"], data["periods"]
    if not rows or not 1 <= len(rows) <= 10000 or periods != sorted(set(periods), key=period_key):
        raise ValueError("Invalid synthetic periods/row count")
    keys, descriptions = set(), {}
    for row in rows:
        code, quarter = row["ma_chi_tieu"], row["quy_danh_gia"]
        period_key(quarter)
        if (not isinstance(code, str) or not code or (code, quarter) in keys
                or code != row["ma_chi_tieu_goc"] or row["nhom_don_vi"] != code.split("-")[0]
                or row["source_page"] is not None or row["minh_chung_type"] != "synthetic"
                or row["file_nguon"] != "cusc_multiperiod_synthetic.json"
                or not row["minh_chung_path"].startswith("synthetic:")
                or not row["noi_dung_muc_tieu"]):
            raise ValueError("Invalid synthetic identity/provenance")
        keys.add((code, quarter))
        descriptions.setdefault((code,row["nhom_don_vi"]),set()).add(row["noi_dung_muc_tieu"])
        status = row["ket_qua_he_thong"]
        if status not in (PASSED, FAILED, NOT_DUE) or row["ket_qua_goc"].upper() != status:
            raise ValueError("Invalid synthetic status")
        for raw_key in ("muc_dat", "muc_dang_ky"):
            raw = row[raw_key]
            try: value = float(raw.replace("%", "").replace(",", ".").strip()) if raw is not None else None
            except ValueError: value = None
            actual = row[raw_key+"_numeric"]
            if value is not None and not math.isfinite(value): raise ValueError("Non-finite fixture number")
            if not same_value(actual, value): raise ValueError("Raw and numeric fixture values disagree")
    if set(periods) != {row["quy_danh_gia"] for row in rows} or any(len(v)>1 for v in descriptions.values()):
        raise ValueError("Ambiguous descriptions or incomplete periods")
    counts={name:sum(row["ket_qua_he_thong"]==status for row in rows) for name,status in
            (("passed_rows",PASSED),("failed_rows",FAILED),("not_due_rows",NOT_DUE))}
    counts.update(source_rows=len(rows), original_indicator_codes=len(descriptions),
                  evaluated_rows=counts["passed_rows"]+counts["failed_rows"])
    if any(expected.get(key)!=value for key,value in counts.items()): raise ValueError("Synthetic expected counts disagree")
    summary, comparison, dictionary, coverage = derive_multiperiod_expectations(rows)
    for label, calculated, keys in (("summary",summary,("quy_danh_gia","nhom_don_vi")),
                                    ("comparison",comparison,("ma_chi_tieu","quy_danh_gia")),
                                    ("dictionary",dictionary,("ma_chi_tieu","nhom_don_vi"))):
        golden=expected[label]
        if not golden or any(set(row)!=set(calculated[0]) for row in golden):
            raise ValueError("Incomplete golden fields: "+label)
        assert_records(calculated,golden,keys,label)
    output_counts=dict(zip(TABLES,(len(summary),len(rows),len(comparison),len(dictionary))))
    if expected["output_rows"]!=output_counts: raise ValueError("Invalid output counts")
    if set(data.get("coverage",[]))!=MULTIPERIOD_CASES or any(not coverage[name] for name in MULTIPERIOD_CASES):
        raise ValueError("Fixture does not exercise every claimed scenario")
    return data


def read_fixture(path):
    """Validate the portable JSON without Spark, Docker, PDF libraries or network."""
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("fixture_version") == 2:
        validate_multiperiod_fixture(data)
        if "forecast_expected" in data:
            assert_records(forecast(data["rows"]), data["forecast_expected"], ("ma_chi_tieu",), "forecast fixture")
        return data
    if (data.get("fixture_version") != 1 or data.get("dataset") != "kpi.cusc"
            or data.get("period") != "Q1/2026"
            or not re.fullmatch("[0-9a-f]{64}", data.get("source_document", {}).get("sha256", ""))):
        raise ValueError("Invalid fixture identity/provenance")
    rows, expected = data["rows"], data["expected"]
    if not rows or len(rows) != expected["source_rows"] or len(rows) > 10000:
        raise ValueError("Invalid fixture row count")
    keys, originals, counts, groups = set(), set(), {}, {}
    for row in rows:
        code, quarter = row["ma_chi_tieu"], row["quy_danh_gia"]
        if (quarter != data["period"] or (code, quarter) in keys
                or row["nhom_don_vi"] != row["ma_chi_tieu_goc"].split("-")[0]
                or type(row["source_page"]) is not int or not 1 <= row["source_page"] <= 4
                or not row["noi_dung_muc_tieu"] or row["file_nguon"] != data["source_document"]["filename"]):
            raise ValueError("Invalid fixture key, source page or business fields")
        keys.add((code, quarter)); originals.add(row["ma_chi_tieu_goc"])
        status = row["ket_qua_he_thong"]
        if status not in (PASSED, FAILED, NOT_DUE) or row["ket_qua_goc"].upper() != status:
            raise ValueError("Fixture must preserve the document's status")
        counts[status] = counts.get(status, 0) + 1
        for raw_key in ("muc_dat", "muc_dang_ky"):
            try:
                number = float(row[raw_key].replace("%", "").replace(",", ".").strip())
            except ValueError:
                number = None
            actual = row[raw_key + "_numeric"]
            if actual is not None and (type(actual) not in (float, int) or not math.isfinite(actual)):
                raise ValueError("Invalid numeric fixture value")
            if actual != number:
                raise ValueError("Raw and numeric values disagree")
        if status != NOT_DUE:
            groups.setdefault(row["nhom_don_vi"], []).append(row)
    if (len(originals) != expected["original_indicator_codes"]
            or counts.get(PASSED, 0) != expected["passed_rows"]
            or counts.get(FAILED, 0) != expected["failed_rows"]
            or counts.get(NOT_DUE, 0) != expected["not_due_rows"]
            or counts.get(PASSED, 0) + counts.get(FAILED, 0) != expected["evaluated_rows"]
            or set(groups) != set(expected["summary"])):
        raise ValueError("Fixture expected counts disagree with document rows")
    def rounded(value):
        return float(value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
    for group, items in groups.items():
        total = sum((Decimal(str(r["muc_dat_numeric"])) if r["muc_dat_numeric"] is not None else Decimal(0)
                     for r in items), Decimal(0))
        passed = sum(r["ket_qua_he_thong"] == PASSED for r in items)
        calculated = {"tong_chi_tieu_danh_gia": len(items), "so_chi_tieu_dat": passed,
                      "so_chi_tieu_khong_dat": sum(r["ket_qua_he_thong"] == FAILED for r in items),
                      "ty_le_hoan_thanh_phan_tram": rounded(Decimal(passed) / len(items) * 100),
                      "sum_muc_dat_numeric": rounded(total), "avg_muc_dat_numeric": rounded(total / len(items))}
        if any(expected["summary"][group].get(key) != value for key, value in calculated.items()):
            raise ValueError("Hand-calculated summary disagrees with fixture: " + group)
    return data


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fingerprint(project):
    digest = hashlib.sha256()
    for path in sorted(project.rglob("*")):
        if path.is_file() and path.suffix in (".sql", ".yml", ".yaml"):
            digest.update(path.relative_to(project).as_posix().encode())
            digest.update(b"\0")
            digest.update(path.read_bytes())
    return digest.hexdigest()


def write(path, value):
    # docker cp can leave an existing report owned by root. The run directory
    # belongs to the Airflow user: create our own file there and replace the
    # directory entry instead of truncating a file owned by another user.
    temporary = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, ensure_ascii=False), encoding="utf-8")
    temporary.replace(path)


def host(args):
    if args.prepare:
        fixture_name = args.fixture
        fixture_file = FIXTURES[fixture_name]
        if args.source == "main" and fixture_name != "pdf_q1_2026":
            raise ValueError("--fixture applies only to --source fixture")
        fixture = read_fixture(ROOT / fixture_file) if args.source == "fixture" else None
        if fixture and len(fixture["rows"]) > args.max_source_rows:
            raise ValueError("Fixture exceeds the source row bound")
        tag = uuid.uuid4().hex[:10]
        folder = ROOT / ".runtime/kpi-dbt" / tag
        folder.mkdir(parents=True)
        files = ["scripts/verify_kpi_dbt_sandbox.py", "lakehouse/spark/spark_silver_to_gold.py",
                 "lakehouse/spark/dbt_gold_contract.py", "lakehouse/spark/dbt_gold_runtime.py",
                 "lakehouse/spark/kpi_gold_orchestration.py", "lakehouse/spark/dbt_gold_metadata.py",
                 "lakehouse/spark/java/GoldMetadataGuard.java", "lakehouse/spark/nessie_catalog_utils.py",
                 "lakehouse/spark/env_config.py", "lakehouse/dbt/service/worker.py",
                 "lakehouse/dbt/service/result_gate.py", "lakehouse/spark/tests/kpi_forecast_reference.py"]
        plan = {"version": 2, "tag": tag, "run_id": "kpi_k1_" + tag,
                "target": "dbt_gold_test_kpi_" + tag,
                "baseline": "dbt_gold_test_kpi_" + tag + "_spark",
                "max_rows": args.max_source_rows, "scheduler": args.scheduler,
                "files": {name: sha(ROOT / name) for name in files},
                "project_sha256": fingerprint(ROOT / "lakehouse/dbt/api_gold"),
                "production_publish": False, "dag_trigger": False}
        plan["input"] = {"mode": args.source}
        if fixture:
            raw = (ROOT / fixture_file).read_bytes()
            (folder / "fixture.json").write_bytes(raw)
            plan["input"].update(path=fixture_file, sha256=hashlib.sha256(raw).hexdigest(),
                                 fixture_name=fixture_name, fixture_version=fixture["fixture_version"],
                                 rows=len(fixture["rows"]), periods=fixture_periods(fixture))
            if fixture["fixture_version"] == 1:
                plan["input"].update(period=fixture["period"], document_sha256=fixture["source_document"]["sha256"])
        write(folder / "plan.json", plan)
        print("KPI_SANDBOX_PLAN=" + str(folder / "plan.json"))
        print("KPI_INPUT_MODE=" + args.source)
        if fixture:
            print("KPI_FIXTURE_NAME=" + fixture_name)
            print("KPI_FIXTURE_ROWS=" + str(len(fixture["rows"])))
        print("PREPARED_ONLY=True")
        return
    path = args.plan.resolve()
    folder = path.parent
    plan = json.loads(path.read_text(encoding="utf-8"))
    if (not re.fullmatch("[0-9a-f]{10}", plan["tag"])
            or folder != ROOT / ".runtime/kpi-dbt" / plan["tag"]
            or not 1 <= plan["max_rows"] <= 10000
            or plan.get("production_publish") is not False or plan.get("dag_trigger") is not False):
        raise ValueError("Invalid sandbox plan")
    if not args.cleanup:
        if plan.get("version") != 2 or plan.get("input", {}).get("mode") not in ("fixture", "main"):
            raise RuntimeError("Prepare a new v2 plan; do not replay old plans")
        if any(sha(ROOT / name) != digest for name, digest in plan["files"].items()):
            raise RuntimeError("Code changed; prepare a new plan")
        if fingerprint(ROOT / "lakehouse/dbt/api_gold") != plan["project_sha256"]:
            raise RuntimeError("Models changed; prepare a new plan")
        if plan["input"]["mode"] == "fixture":
            fixture_file = plan["input"].get("path")
            if (fixture_file not in FIXTURES.values() or sha(ROOT / fixture_file) != plan["input"]["sha256"]
                    or sha(folder / "fixture.json") != plan["input"]["sha256"]):
                raise RuntimeError("Fixture changed; prepare a new plan")
            read_fixture(folder / "fixture.json")
    if args.check:
        print("KPI_CONFIG_CHECK=PASS; runtime readiness and parity not yet tested")
        return
    # Copy only the diagnostic entry point and its small plan/evidence, no repository clone.
    destination = "/tmp/kpi-k1-" + plan["tag"]
    def command(argv, timeout=60, log=None):
        result = subprocess.run(argv, cwd=ROOT, capture_output=True, timeout=timeout)
        if log: log.write_bytes(result.stdout + result.stderr)
        if result.returncode: raise RuntimeError("Sandbox command failed; inspect " + str(log))
    command(["docker", "exec", plan["scheduler"], "mkdir", "-p", destination])
    command(["docker", "cp", str(Path(__file__).resolve()), plan["scheduler"] + ":" + destination + "/tool.py"])
    command(["docker", "cp", str(path), plan["scheduler"] + ":" + destination + "/plan.json"])
    if not args.cleanup and plan["input"]["mode"] == "fixture":
        command(["docker", "cp", str(folder / "fixture.json"), plan["scheduler"] + ":" + destination + "/fixture.json"])
    if args.cleanup and (folder / "report.json").exists():
        command(["docker", "cp", str(folder / "report.json"), plan["scheduler"] + ":" + destination + "/report.json"])
    failure = None
    try:
        command(["docker", "exec", "-e", "PYTHONDONTWRITEBYTECODE=1", "-e", "PYTHONPATH=/opt/airflow/spark",
                 plan["scheduler"], "python", destination + "/tool.py", "--inside",
                 "cleanup" if args.cleanup else "run", "--plan", destination + "/plan.json"],
                timeout=2400, log=folder / ("cleanup.log" if args.cleanup else "run.log"))
    except BaseException as exc:
        failure = exc
        raise
    finally:
        try:
            command(["docker", "cp", plan["scheduler"] + ":" + destination + "/report.json", str(folder / "report.json")])
        except Exception:
            if failure is None:
                raise
            print("KPI_REPORT_COPY=FAILED; inspect run.log/cleanup.log and retain sandbox refs")
        print("KPI_SANDBOX_REPORT=" + str(folder / "report.json"))
        if (folder / "report.json").exists():
            result = json.loads((folder / "report.json").read_text(encoding="utf-8"))
            print("KPI_SANDBOX_STATUS=" + result["status"])
            print("KPI_SANDBOX_CLEANUP=" + result["cleanup"])


def compare_frames(expected, actual):
    left_schema = [(f.name, f.dataType.simpleString()) for f in expected.schema]
    right_schema = [(f.name, f.dataType.simpleString()) for f in actual.schema]
    if left_schema != right_schema:
        raise RuntimeError("Schema mismatch: " + repr((left_schema, right_schema)))
    timestamp_cols = {f.name for f in expected.schema if f.dataType.simpleString().startswith("timestamp")}
    names = [f.name for f in expected.schema if f.name not in timestamp_cols]
    keys = ["quy_danh_gia", "nhom_don_vi"] if "tong_chi_tieu_danh_gia" in names else ["ma_chi_tieu", "quy_danh_gia"] if "quy_danh_gia" in names else ["ma_chi_tieu", "nhom_don_vi"]
    def index(frame):
        result = {}
        for row in frame.collect():
            data = row.asDict()
            if any(data[c] is None for c in timestamp_cols): raise RuntimeError("Missing generated timestamp")
            key = tuple(data[c] for c in keys)
            if key in result: raise RuntimeError("Duplicate business key")
            result[key] = data
        return result
    left, right = index(expected), index(actual)
    if left.keys() != right.keys(): raise RuntimeError("Row/key mismatch")
    for key in left:
        for col in names:
            a, b = left[key][col], right[key][col]
            if isinstance(a, float) and isinstance(b, float):
                equal = (math.isnan(a) and math.isnan(b)) or math.isclose(a, b, abs_tol=1e-9, rel_tol=1e-12)
            else: equal = a == b
            if not equal: raise RuntimeError("Parity mismatch at column " + col + "; see source contract")
    return {"status": "PASS", "rows": len(left), "schema": left_schema,
            "timestamp_check": "non-null; run-specific values excluded", "absolute_tolerance": 1e-9, "relative_tolerance": 1e-12}


def seed_fixture(spark, gold, ref, tag, fixture):
    """Create new files once; publish their pointer only on the owned source ref.

    Never replace an inherited Iceberg table: its files may still be used by main.
    Both engines fork from the exact seeded hash, sharing the same source snapshot.
    """
    from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
    if ref != "dbt_gold_test_kpi_" + tag + "_source":
        raise ValueError("Fixture seed escaped the owned source ref")
    spark.sql("USE REFERENCE " + ref + " IN lakehouse")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
    columns = ["file_nguon", "ma_chi_tieu", "nhom_don_vi", "quy_danh_gia", "noi_dung_muc_tieu",
               "dinh_ky_thu_thap", "muc_dang_ky", "muc_dang_ky_numeric", "muc_dat", "muc_dat_numeric",
               "ket_qua_he_thong", "nguyen_nhan", "hanh_dong_khac_phuc", "minh_chung_type", "minh_chung_path",
               "ma_chi_tieu_goc", "source_page", "source_submetric"]
    schema = StructType([StructField(name, DoubleType() if name.endswith("_numeric") else
                                    IntegerType() if name == "source_page" else StringType(), True) for name in columns])
    rows = [tuple(row[name] for name in columns) for row in fixture["rows"]]
    physical = "kpi_fixture_" + tag
    spark.createDataFrame(rows, schema).writeTo("lakehouse.silver." + physical).using("iceberg").tableProperty(
        "gc.enabled", "false").tableProperty("write.metadata.delete-after-commit.enabled", "false").create()
    current_hash = gold.head(ref)
    candidate = copy.deepcopy(gold.content(ref, "silver." + physical, current_hash))
    if not candidate or candidate.get("type") != "ICEBERG_TABLE":
        raise RuntimeError("Fixture physical table was not created")
    original = gold.content(ref, "silver.kpi_cusc_master", current_hash)
    if original:
        candidate["id"] = original["id"]
    else:
        candidate.pop("id", None)
    operation = {"type": "PUT", "key": {"elements": ["silver", "kpi_cusc_master"]}, "content": candidate}
    if original:
        operation["expectedContent"] = original
    result = gold.api("POST", "/trees/branch/" + ref + "/commit", params={"expectedHash": current_hash},
                      json={"commitMeta": {"message": "K1 isolated fixture " + tag}, "operations": [operation]})
    source = gold.content(ref, "silver.kpi_cusc_master", result["hash"])
    if not source or source.get("metadataLocation") != candidate["metadataLocation"]:
        raise RuntimeError("Fixture source pointer readback failed")
    return result["hash"], source, physical


def expected_fixture_tables(fixture):
    """Normalize both fixture versions into explicit keyed golden rows."""
    if fixture["fixture_version"] == 2:
        return {name: fixture["expected"][key] for name,key in
                (("kpi_tong_hop_don_vi","summary"),("kpi_so_sanh_ky","comparison"),("dm_chi_tieu","dictionary"))}
    _, comparison, dictionary, _ = derive_multiperiod_expectations(fixture["rows"])
    summary = [dict(quy_danh_gia=fixture["period"],nhom_don_vi=group,**fields)
               for group,fields in fixture["expected"]["summary"].items()]
    return dict(kpi_tong_hop_don_vi=summary,kpi_so_sanh_ky=comparison,dm_chi_tieu=dictionary)


def check_fixture_outputs(frames, fixture):
    """Check persisted golden rows for each quarter/unit and indicator/quarter."""
    expected = fixture["expected"]
    if set(frames) != set(TABLES):
        raise RuntimeError("Fixture output bundle must contain exactly four tables")
    for name, frame in frames.items():
        if frame.count() != expected["output_rows"][name]:
            raise RuntimeError("Fixture output row count mismatch: " + name)
    keys = {"kpi_tong_hop_don_vi":("quy_danh_gia","nhom_don_vi"),
            "kpi_so_sanh_ky":("ma_chi_tieu","quy_danh_gia"),"dm_chi_tieu":("ma_chi_tieu","nhom_don_vi")}
    try:
        for name, golden in expected_fixture_tables(fixture).items():
            assert_records([row.asDict() for row in frames[name].collect()], golden, keys[name], name)
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    result = {"status":"PASS","source_rows":len(fixture["rows"]),"periods":fixture_periods(fixture),
              "fixture_type":"synthetic" if fixture["fixture_version"] == 2 else "pdf",
              "limitations":"No prediction, dashboard or performance acceptance"}
    if fixture["fixture_version"] == 2:
        _,_,_,coverage = derive_multiperiod_expectations(fixture["rows"])
        result["coverage"] = coverage
    else:
        result["period"] = fixture["period"]
        result["limitations"] = "Single quarter; non-null LAG/growth and multi-year ordering are not covered"
    return result


def inside(args):
    sys.path.insert(0, "/opt/airflow/spark")
    import dbt_gold_runtime as gold
    from dbt_gold_contract import identity
    from kpi_gold_orchestration import CONFIG, execute
    import requests
    from unittest.mock import patch
    path = args.plan
    plan = json.loads(path.read_text(encoding="utf-8"))
    tag = plan["tag"]
    if not re.fullmatch("[0-9a-f]{10}", tag): raise ValueError("Invalid tag")
    target, baseline_ref = "dbt_gold_test_kpi_" + tag, "dbt_gold_test_kpi_" + tag + "_spark"
    source_ref = "dbt_gold_test_kpi_" + tag + "_source"
    if plan["target"] != target or plan["baseline"] != baseline_ref or plan["run_id"] != "kpi_k1_" + tag:
        raise ValueError("Invalid owned identities")
    _, candidate_ref, _ = identity(CONFIG.dataset, plan["run_id"])
    report_path = path.parent / "report.json"
    report = json.loads(report_path.read_text(encoding="utf-8")) if report_path.exists() else {
        "status": "NOT_RUN", "tag": tag, "owned_refs": [], "tables": {},
        "main_write_requested": False, "dag_triggered": False, "cleanup": "NOT_RUN"}
    def save(): write(report_path, report)
    def cleanup():
        allowed = {target, baseline_ref, candidate_ref, source_ref}
        # Do not delete a candidate while its worker may still be writing.
        response = requests.get(gold.WORKER + "/jobs/" + identity(CONFIG.dataset, plan["run_id"])[0], timeout=15)
        if response.status_code == 200 and response.json().get("status") in ("running", "queued"):
            raise RuntimeError("Worker is active; retain refs and retry cleanup after it finishes")
        if response.status_code not in (200, 404, 409): response.raise_for_status()
        if report.get("tag") != tag or any(ref not in allowed for ref in report["owned_refs"]):
            raise RuntimeError("Ownership evidence invalid")
        for ref in list(reversed(report["owned_refs"])):
            r = requests.get(gold.NESSIE_API_URL.rstrip("/") + "/trees/tree/" + ref, timeout=15)
            if r.status_code != 404:
                r.raise_for_status()
                requests.delete(gold.NESSIE_API_URL.rstrip("/") + "/trees/branch/" + ref,
                                params={"expectedHash": r.json()["hash"]}, timeout=30).raise_for_status()
            report["owned_refs"].remove(ref)
            save()
        report["cleanup"] = "PASS; S3 files, worker artifacts and state retained"
        save()
    if args.inside == "cleanup":
        if not report_path.exists(): raise RuntimeError("Ownership report is required for cleanup")
        cleanup(); return
    if report["status"] != "NOT_RUN": raise RuntimeError("Use a new plan; completed/failed runs are not replayed")
    spark = None
    report["status"] = "RUNNING"
    save()
    os.environ["GOLD_TARGET_REF"] = target
    try:
        for name, digest in plan["files"].items():
            if name.startswith("lakehouse/spark/"):
                if sha(Path("/opt/airflow/spark") / name.removeprefix("lakehouse/spark/")) != digest:
                    raise RuntimeError("Scheduler code differs from prepared plan")
        if plan.get("version") != 2 or plan.get("input", {}).get("mode") not in ("fixture", "main"):
            raise RuntimeError("Prepare a new v2 plan")
        fixture = None
        if plan["input"]["mode"] == "fixture":
            fixture_path = path.parent / "fixture.json"
            if sha(fixture_path) != plan["input"]["sha256"]:
                raise RuntimeError("Copied fixture fingerprint mismatch")
            fixture = read_fixture(fixture_path)
            report["fixture"] = {"sha256": plan["input"]["sha256"], "source_document": fixture.get("source_document"),
                                 "provenance":fixture.get("provenance"),"periods":fixture_periods(fixture),
                                 "rows": len(fixture["rows"]), "expected": fixture["expected"]}
        report["input_mode"] = plan["input"]["mode"]
        report["main_before"] = gold.head("main")
        base_hash = report["main_before"]
        report["main_source_before"] = gold.content("main", "silver.kpi_cusc_master", base_hash)
        source = report["main_source_before"]
        if fixture is None and (not source or source.get("type") != "ICEBERG_TABLE"):
            raise RuntimeError("KPI Silver is missing; prepare with --source fixture instead")
        if fixture and len(fixture["rows"]) > plan["max_rows"]:
            raise RuntimeError("Fixture exceeds source row bound")
        # Refuse existing identities before claiming ownership.
        refs = (target, baseline_ref, candidate_ref, source_ref) if fixture else (target, baseline_ref, candidate_ref)
        for ref in refs:
            r = requests.get(gold.NESSIE_API_URL.rstrip("/") + "/trees/tree/" + ref, timeout=15)
            if r.status_code != 404: raise RuntimeError("Sandbox ref already exists or cannot be checked")
        import spark_silver_to_gold as baseline
        fork_ref, fork_hash = "main", base_hash
        if fixture:
            gold.api("POST", "/trees/tree", params={"sourceRefName": "main"},
                     json={"type": "BRANCH", "name": source_ref, "hash": base_hash})
            report["owned_refs"].append(source_ref); save()
            spark = baseline.get_spark_session()
            fork_hash, source, physical = seed_fixture(spark, gold, source_ref, tag, fixture)
            fork_ref = source_ref
            report["fixture_physical_table"] = "silver." + physical
        report["source_content"] = source
        report["source_ref"], report["source_ref_hash"] = fork_ref, fork_hash
        for ref in (target, baseline_ref):
            gold.api("POST", "/trees/tree", params={"sourceRefName": fork_ref},
                     json={"type": "BRANCH", "name": ref, "hash": fork_hash})
            report["owned_refs"].append(ref); save()
            if gold.content(ref, "silver.kpi_cusc_master", fork_hash) != source:
                raise RuntimeError("Sandbox forks do not share the same Silver snapshot")
        if spark is None:
            spark = baseline.get_spark_session()
        # Switch BEFORE namespace creation; never execute baseline writes on main.
        spark.sql("USE REFERENCE " + baseline_ref + " IN lakehouse")
        source_frame = spark.table(CONFIG.silver_table)
        n = source_frame.count()
        report["source_rows"] = n
        if not 1 <= n <= plan["max_rows"]: raise RuntimeError("Source missing/empty or exceeds row bound")
        from pyspark.sql import functions as F
        invalid = source_frame.filter(~F.col("quy_danh_gia").rlike(r"^Q[1-4]/[0-9]{4}$") | F.col("quy_danh_gia").isNull() | F.col("ma_chi_tieu").isNull()).count()
        ambiguous = source_frame.groupBy("ma_chi_tieu", "nhom_don_vi").agg(F.countDistinct("noi_dung_muc_tieu").alias("n")).filter("n > 1").count()
        duplicate = source_frame.groupBy("ma_chi_tieu", "quy_danh_gia").count().filter("count > 1").count()
        if invalid or ambiguous or duplicate: raise RuntimeError("Source has invalid periods, ambiguous descriptions or duplicate keys; no semantics changed")
        # Materialize the bounded reference before USE REFERENCE closes/replaces
        # the catalog client. Never evaluate this old DataFrame after switching.
        reference = forecast([row.asDict() for row in source_frame.collect()])
        # Give each Spark output a new physical table; inherited main tables are never replaced.
        baseline_alias = {name: name + "_spark_" + tag for name in TABLES}
        def safe_write(frame, table, ref):
            if ref != baseline_ref: raise RuntimeError("Baseline write escaped sandbox")
            frame.writeTo("lakehouse.gold." + baseline_alias[table.split(".")[-1]]).create()
        def quality(session, summary, detail):
            return original_quality(session, "lakehouse.gold." + baseline_alias[summary.split(".")[-1]],
                                    "lakehouse.gold." + baseline_alias[detail.split(".")[-1]])
        original_quality = baseline.check_quality_gold
        def offline_lineage(): raise RuntimeError("External lineage disabled in sandbox")
        with patch.multiple(baseline, use_main=lambda s: s.sql("USE REFERENCE " + baseline_ref + " IN lakehouse"),
                            create_branch=lambda *a, **k: None, make_branch_name=lambda *a: baseline_ref,
                            merge_branch_to_main=lambda *a: None, preflight_clean_orphaned_gold_tables=lambda *a: None,
                            safe_write_gold_table=safe_write, check_quality_gold=quality, get_client=offline_lineage):
            baseline.run_silver_to_gold(spark)
        expected = {name: spark.table("lakehouse.gold." + alias).cache() for name, alias in baseline_alias.items()}
        for frame in expected.values(): frame.count()
        if fixture:
            report["baseline_fixture_expectations"] = check_fixture_outputs(expected, fixture)
            save()
        # Gold namespace creation applies only to the target sandbox.
        spark.sql("USE REFERENCE " + target + " IN lakehouse")
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
        execute("prepare", plan["run_id"])
        report["owned_refs"].append(candidate_ref); save()
        execute("build", plan["run_id"])
        state = gold.load(CONFIG, plan["run_id"])
        receipt = gold.worker_result(state)
        if receipt.get("project_sha256") != plan["project_sha256"]: raise RuntimeError("Worker project differs from prepared plan")
        execute("validate", plan["run_id"])
        execute("publish", plan["run_id"])
        report["runtime_receipt"] = gold.load(CONFIG, plan["run_id"])
        report["worker_receipt"] = gold.worker_result(report["runtime_receipt"])
        actual_frames = {name: spark.table("lakehouse.gold." + name) for name in TABLES}
        for name, frame in expected.items():
            report["tables"][name] = compare_frames(frame, actual_frames[name])
            frame.unpersist()
            save()
        if fixture:
            report["dbt_fixture_expectations"] = check_fixture_outputs(actual_frames, fixture)
        forecast_frame = spark.table("lakehouse.gold.kpi_du_doan_tuong_lai")
        actual_forecast = [row.asDict() for row in forecast_frame.collect()]
        reference = forecast([row.asDict() for row in source_frame.collect()])
        assert_records(actual_forecast, reference, ("ma_chi_tieu",), "chronological WMA")
        from pyspark.sql.types import TimestampType, StringType, DoubleType
        expected_forecast_schema = [(name, "timestamp" if name == "thoi_gian_du_doan" else
            "double" if name in ("muc_dat_hien_tai", "muc_dat_du_doan", "avg_growth_pct") else "string") for name in
            ("ma_chi_tieu", "nhom_don_vi", "ten_phong_ban", "quy_hien_tai", "muc_dat_hien_tai",
             "quy_du_doan", "muc_dat_du_doan", "avg_growth_pct", "thoi_gian_du_doan")]
        if forecast_frame.dtypes != expected_forecast_schema:
            raise RuntimeError("Forecast schema mismatch")
        departments = {row["ma_chi_tieu"]: row["ten_phong_ban"] for row in actual_frames["kpi_so_sanh_ky"].collect()}
        if any(row["thoi_gian_du_doan"] is None or row["ten_phong_ban"] != departments[row["ma_chi_tieu"]] for row in actual_forecast):
            raise RuntimeError("Forecast timestamp/department mismatch")
        if fixture and "forecast_expected" in fixture:
            assert_records(actual_forecast, fixture["forecast_expected"], ("ma_chi_tieu",), "forecast golden")
        report["forecast"] = {"status": "PASS", "rows": len(reference), "reference": "independent chronological Decimal WMA",
                              "legacy_ordering_difference": "intentional; year-quarter instead of string quarter",
                              "full_wma_fixture": bool(fixture and "forecast_expected" in fixture)}
        if gold.content(target, "silver.kpi_cusc_master", gold.head(target)) != source:
            raise RuntimeError("Sandbox Silver changed")
        report["main_after"] = gold.head("main")
        if report["main_after"] != base_hash: raise RuntimeError("Main changed during run; results require review")
        report["status"] = "PARITY_PASS"
    except Exception as exc:
        report.update(status="FAIL", error_type=type(exc).__name__, error=str(exc))
        raise
    finally:
        try:
            if "main_before" in report:
                report["main_after"] = gold.head("main")
                report["main_unchanged"] = report["main_after"] == report["main_before"]
                if not report["main_unchanged"]:
                    report["status"] = "FAIL"
                    report["main_review_required"] = True
        except Exception:
            report["main_unchanged"] = "UNVERIFIED"
            report["status"] = "FAIL"
        try:
            if spark is not None: spark.stop()
        finally:
            save()
        # Cleanup is explicit so failed evidence remains available for diagnosis.


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    for flag in ("prepare", "check", "run", "cleanup"): modes.add_argument("--"+flag, action="store_true")
    modes.add_argument("--inside", choices=("run", "cleanup"), help=argparse.SUPPRESS)
    parser.add_argument("--plan", type=Path)
    parser.add_argument("--scheduler", default="demo-airflow-scheduler")
    parser.add_argument("--max-source-rows", type=int, default=10000)
    parser.add_argument("--source", choices=("fixture", "main"), default="fixture",
                        help="Input mode when preparing a new plan; default uses PDF-derived sandbox fixture")
    parser.add_argument("--fixture", choices=sorted(FIXTURES), default="pdf_q1_2026",
                        help="Fixture to pin when preparing with --source fixture")
    args = parser.parse_args()
    if not 1 <= args.max_source_rows <= 10000: parser.error("Row bound must be 1..10000")
    if not args.prepare and not args.plan: parser.error("--plan is required")
    inside(args) if args.inside else host(args)


if __name__ == "__main__":
    main()
