"""Reject incomplete, skipped, duplicate or non-build dbt receipts."""
import json
import hashlib
import re
from pathlib import Path


from dbt_gold_contract import contract


def logical_id(unique_id, generic_tests):
    if not isinstance(unique_id, str):
        raise RuntimeError("Invalid dbt node ID")
    parts = unique_id.split(".")
    if len(parts) == 4 and parts[:2] == ["test", "api_gold"] and parts[2] in generic_tests:
        if not re.fullmatch(r"[0-9a-f]{10}", parts[3]):
            raise RuntimeError("Invalid generic-test hash suffix")
        return ".".join(parts[:3])
    if len(parts) != 3 or (parts[:2] == ["test", "api_gold"] and parts[2] in generic_tests):
        raise RuntimeError("Invalid or missing dbt node ID suffix")
    return unique_id


def verify_results(path, dataset, version=None):
    policy = contract(dataset, version)["dbt"]
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if data.get("args", {}).get("which") != "build":
        raise RuntimeError("Only dbt build artifacts are accepted")
    if data.get("metadata", {}).get("dbt_version") != "1.9.8":
        raise RuntimeError("Unexpected dbt artifact version")
    model_names, test_names = policy["expected_models"], policy["expected_tests"]
    expected = {"model.api_gold." + n for n in model_names} | {"test.api_gold." + n for n in test_names}
    rows = data.get("results")
    if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
        raise RuntimeError("Missing dbt results")
    # dbt generic tests append a hash. Count logical rules, not suffix variants:
    # two hashes for one rule cannot stand in for a missing required rule.
    ids = [logical_id(r.get("unique_id"), set(policy.get("generic_tests", ()))) for r in rows]
    if len(ids) != len(expected) or set(ids) != expected:
        raise RuntimeError("Incomplete, duplicate or unexpected dbt nodes")
    for row in rows:
        test = row["unique_id"].startswith("test.")
        if row.get("status") != ("pass" if test else "success"):
            raise RuntimeError("A dbt model/test failed, warned or was skipped")
        if test and (type(row.get("failures")) is not int or row["failures"] != 0):
            raise RuntimeError("Missing or nonzero data-test failure count")
    return {"models": len(model_names), "tests": len(test_names), "command": "build"}


def verify_sealed_results(path, dataset, expected_sha256, version=None):
    if hashlib.sha256(Path(path).read_bytes()).hexdigest() != expected_sha256:
        raise RuntimeError("Sealed build artifact changed")
    return verify_results(path, dataset, version)
