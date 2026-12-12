"""Dedicated deployment worker. Run separately from the portal backend."""

import hmac
import json
import os
import re
import subprocess
from pathlib import Path
from threading import Lock

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, ConfigDict
import yaml

from lakehouse.api_models import bundle_checksum

app = FastAPI()
_lock = Lock()


class DeploymentRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    dataset_id: str
    model_version: str
    checksum: str
    artifact: dict


def publish_bundle(request, checkout, branch, rollout):
    dataset, version = request.dataset_id, request.model_version
    if not re.fullmatch(r"[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*", dataset) or not re.fullmatch(
        r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)", version,
    ):
        raise HTTPException(422, "Định danh bản phát hành không hợp lệ.")
    definition, schema = request.artifact.get("definition"), request.artifact.get("schema")
    stem = dataset + "." + version
    if (not isinstance(definition, dict) or not isinstance(schema, dict)
            or definition.get("dataset_id") != dataset or definition.get("model_version") != version
            or definition.get("json_schema_path") != stem + ".schema.json"
            or definition.get("portal_release") is not True
            or bundle_checksum(definition, schema) != request.checksum):
        raise HTTPException(422, "Bundle không khớp định danh hoặc checksum.")

    def git(*args):
        return subprocess.run(["git", "-C", str(checkout), *args], check=True, capture_output=True,
                              text=True, timeout=25).stdout.strip()

    root = checkout / "lakehouse/api_models/definitions"
    yaml_file = root / (stem + ".yaml")
    schema_file = root / (stem + ".schema.json")
    files = [str(path.relative_to(checkout)) for path in (yaml_file, schema_file)]
    try:
        if git("branch", "--show-current") != branch or git("status", "--porcelain"):
            raise HTTPException(503, "Git checkout phát hành cần sạch và đúng nhánh cấu hình.")
        git("pull", "--ff-only", "origin", branch)
        if yaml_file.exists() or schema_file.exists():
            if (not yaml_file.is_file() or not schema_file.is_file()
                    or bundle_checksum(yaml.safe_load(yaml_file.read_text(encoding="utf-8")),
                                       json.loads(schema_file.read_text(encoding="utf-8"))) != request.checksum):
                raise HTTPException(409, "Định nghĩa Git hiện có không khớp bundle.")
        else:
            for path in root.glob("*.y*ml"):
                existing = yaml.safe_load(path.read_text(encoding="utf-8"))
                if isinstance(existing, dict) and (existing.get("dataset_id"), existing.get("model_version")) == (dataset, version):
                    raise HTTPException(409, "Phiên bản đã tồn tại dưới tên file khác.")
            yaml_file.write_text(yaml.safe_dump(definition, sort_keys=False), encoding="utf-8")
            schema_file.write_text(json.dumps(schema, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            git("add", "--", *files)
            git("commit", "-m", f"Publish API model {dataset}@{version}", "--", *files)
        commit = git("log", "-1", "--format=%H", "--", *files)
        git("push", "origin", f"HEAD:refs/heads/{branch}")
        required = {"backend", "airflow", "spark", "gx"}
        if definition.get("gold_table"):
            required.add("dbt")
        result = subprocess.run(
            rollout, input=json.dumps({"commit": commit, "checksum": request.checksum,
                                       "dataset_id": dataset, "model_version": version, "artifact_paths": files,
                                       "runtimes": sorted(required)}),
            cwd=checkout, text=True, capture_output=True, check=True, timeout=45,
        )
        verified = json.loads(result.stdout)
        if not isinstance(verified, dict) or any(verified.get(runtime) != request.checksum for runtime in required):
            raise ValueError
        return {"checksum": request.checksum, "commit": commit, "runtimes": verified}
    except (OSError, ValueError, subprocess.SubprocessError, yaml.YAMLError):
        raise HTTPException(503, "Phát hành chưa được xác nhận. Kiểm tra Git checkout hoặc rollout hook.") from None


@app.post("/deploy")
def deploy(request: DeploymentRequest, authorization: str | None = Header(default=None)):
    token = os.getenv("API_MODEL_DEPLOY_TOKEN", "")
    if not token or not hmac.compare_digest((authorization or "").encode(), ("Bearer " + token).encode()):
        raise HTTPException(403, "Từ chối yêu cầu triển khai.")
    checkout = os.getenv("API_MODEL_DEPLOY_CHECKOUT")
    branch = os.getenv("API_MODEL_DEPLOY_BRANCH")
    try:
        rollout = json.loads(os.getenv("API_MODEL_DEPLOY_HOOK") or "[]")
    except ValueError:
        rollout = []
    if not checkout or not branch or not isinstance(rollout, list) or not rollout or not all(isinstance(arg, str) for arg in rollout):
        raise HTTPException(503, "Worker thiếu cấu hình Git hoặc rollout.")
    if not _lock.acquire(blocking=False):
        from fastapi.responses import JSONResponse

        return JSONResponse({"status": "pending"}, status_code=202)
    try:
        return publish_bundle(request, Path(checkout).resolve(), branch, rollout)
    finally:
        _lock.release()
