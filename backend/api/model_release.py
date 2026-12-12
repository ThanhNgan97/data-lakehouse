"""Read-only sample checks and a Git deployment-worker contract for API releases."""

import os
import re
from urllib.parse import urlsplit

import requests
from fastapi import HTTPException
from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry
import yaml

from lakehouse.api_models import bundle_checksum, get_model, model_checksum


def evaluate_rows(rows, preview, configuration):
    schema = preview["json_schema"]
    validator = Draft202012Validator(schema, format_checker=FormatChecker(), registry=Registry())
    failed = []
    duplicates = set()
    control_fields = {configuration.record_id_field, configuration.updated_at_field} - {""}
    key_field = next((field.source for field in configuration.fields
                      if field.included and field.target == configuration.business_key), None)
    for index, row in enumerate(rows, 1):
        issues = set()
        if configuration.layer != "bronze":
            field_schema = schema
            document = row
            if "data" in schema.get("properties", {}):
                field_schema = schema["properties"]["data"].get("items", {})
                document = {
                    "data": [row], "source_system": "api", "generated_at": "2000-01-01T00:00:00Z",
                    "dataset": schema["properties"].get("dataset", {}).get("const"),
                    "schema_version": schema["properties"].get("schema_version", {}).get("const"),
                }
            for problem in validator.iter_errors(document):
                path = list(problem.absolute_path)
                if path[:2] == ["data", 0]:
                    path = path[2:]
                field = path[0] if path else None
                # Schema paths describe the contract. Raw source values never enter the report.
                issues.add((field if isinstance(field, str) and field in field_schema.get("properties", {}) else None,
                            "schema"))
            for field in control_fields:
                if row.get(field) is None or row[field] == "":
                    issues.add((field, "required_control_field"))
            for field in configuration.fields:
                if not field.included or type(row.get(field.source)) is not int:
                    continue
                bits = 32 if field.spark_type == "integer" else 64 if field.spark_type == "long" else None
                if bits and not -(2 ** (bits - 1)) <= row[field.source] < 2 ** (bits - 1):
                    issues.add((field.source, "integer_overflow"))
            if key_field:
                value = row.get(key_field)
                if type(value) not in (str, int, float, bool) or value == "":
                    issues.add((key_field, "missing_key"))
                elif value in duplicates:
                    issues.add((key_field, "duplicate_key"))
                else:
                    duplicates.add(value)
        if issues:
            failed.append({"row": index, "issues": [
                {"field": field, "code": code} for field, code in sorted(issues, key=lambda issue: (issue[0] or "", issue[1]))
            ]})
    return {"total": len(rows), "valid": len(rows) - len(failed), "invalid": len(failed), "issues": failed}


def artifact_for_preview(preview):
    if not preview["yaml"]:
        return None
    definition = yaml.safe_load(preview["yaml"])
    definition["portal_release"] = True
    return {"definition": definition, "schema": preview["json_schema"],
            "checksum": bundle_checksum(definition, preview["json_schema"])}


def deployment_configured():
    url = urlsplit(os.getenv("API_MODEL_DEPLOY_URL", ""))
    return bool(url.scheme == "https" and url.hostname and not url.username and not url.password
                and not url.query and not url.fragment and os.getenv("API_MODEL_DEPLOY_TOKEN"))


def submit_deployment(release):
    """The worker must persist its receipt across idempotent retries."""
    if not deployment_configured():
        raise HTTPException(503, "Chưa cấu hình dịch vụ phát hành và xác nhận runtime.")
    try:
        response = requests.post(
            os.environ["API_MODEL_DEPLOY_URL"],
            headers={"Authorization": "Bearer " + os.environ["API_MODEL_DEPLOY_TOKEN"],
                     "Idempotency-Key": release.checksum},
            json={"dataset_id": release.dataset_id, "model_version": release.model_version,
                  "checksum": release.checksum, "artifact": release.artifact},
            allow_redirects=False, timeout=(3, 90),
        )
        if response.status_code == 202:
            return None
        if response.status_code != 200:
            raise ValueError
        receipt = response.json()
        runtimes = {"backend", "airflow", "spark", "gx"}
        if release.artifact["definition"].get("gold_table"):
            runtimes.add("dbt")
        if (not isinstance(receipt, dict) or receipt.get("checksum") != release.checksum
                or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", str(receipt.get("commit", "")))
                or not isinstance(receipt.get("runtimes"), dict)
                or any(receipt["runtimes"].get(runtime) != release.checksum for runtime in runtimes)):
            raise ValueError
        model = get_model(release.dataset_id, release.model_version)
        if model_checksum(model) != release.checksum:
            raise ValueError
        return receipt["commit"]
    except (requests.RequestException, OSError, TypeError, ValueError):
        raise HTTPException(502, "Chưa xác nhận được bundle đã triển khai. Có thể thử lại cùng yêu cầu.")
