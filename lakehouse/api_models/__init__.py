"""Shared model discovery without Spark or database dependencies."""

from __future__ import annotations

import os
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

import yaml


@dataclass(frozen=True)
class ApiModel:
    dataset_id: str
    model_version: str
    path: Path
    definition: dict


def bundle_checksum(definition: dict, schema: dict) -> str:
    canonical = json.dumps([definition, schema], sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("ascii")).hexdigest()


def model_checksum(model: ApiModel) -> str:
    schema = json.loads((model.path.parent / model.definition["json_schema_path"]).read_text(encoding="utf-8"))
    return bundle_checksum(model.definition, schema)


def load_models() -> dict[tuple[str, str], ApiModel]:
    directory = os.environ.get("API_MODELS_DIR")
    if not directory:
        return {}
    root = Path(directory)
    if not root.is_dir():
        raise ValueError(f"API model directory does not exist: {root}")
    models = {}
    for path in sorted((*root.glob("*.yaml"), *root.glob("*.yml"))):
        try:
            definition = yaml.safe_load(path.read_text(encoding="utf-8"))
        except yaml.YAMLError as exc:
            raise ValueError(f"Invalid API model YAML: {path.name}") from exc
        required = {
            "dataset_id", "model_version", "schema_version", "json_schema_path",
            "fields", "bronze_prefix", "record_id_field", "source_updated_at_field",
            "sample_validation_fields", "source_to_canonical", "business_key",
            "silver_table", "quarantine_table",
        }
        if not isinstance(definition, dict) or required.difference(definition):
            raise ValueError(f"Incomplete API model: {path.name}")
        key = (definition["dataset_id"], definition["model_version"])
        if any(not isinstance(value, str) or not value.strip() for value in key):
            raise ValueError(f"Invalid API model identity: {path.name}")
        if key in models:
            raise ValueError(f"Duplicate API model: {key[0]}@{key[1]}")
        schema = path.parent / definition["json_schema_path"]
        if not schema.is_file():
            raise ValueError(f"Missing JSON Schema for API model {key[0]}@{key[1]}")
        models[key] = ApiModel(*key, path, definition)
    return models


def get_model(dataset_id: str, version: str | None = None) -> ApiModel:
    models = load_models()
    if version is None:
        versions = [model for key, model in models.items() if key[0] == dataset_id]
        if len(versions) == 1:
            return versions[0]
    elif (dataset_id, version) in models:
        return models[dataset_id, version]
    raise ValueError(f"Unsupported or ambiguous API model '{dataset_id}@{version or '*'}'")


def extract_records(payload, records_path: str = "") -> list[dict]:
    if records_path:
        for key in records_path.split("."):
            if not isinstance(payload, dict) or key not in payload:
                raise ValueError(f"Missing records path: {records_path}")
            payload = payload[key]
    elif isinstance(payload, dict) and isinstance(payload.get("data"), list):
        payload = payload["data"]
    records = [payload] if isinstance(payload, dict) else payload
    if not isinstance(records, list) or any(not isinstance(row, dict) for row in records):
        raise ValueError("API records must be a JSON object or a list of objects")
    return records
