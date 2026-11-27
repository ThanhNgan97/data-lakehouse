import json
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
import yaml
from jinja2 import Environment

import api_source_ingestion
from api_models import get_model, load_models
from bronze_writer import S3_BUCKET_NAME


DEMO_MODELS = Path(__file__).resolve().parents[1] / "contracts" / "demo"


def test_load_external_yaml_and_reject_duplicate(tmp_path, monkeypatch):
    monkeypatch.setenv("API_MODELS_DIR", str(tmp_path))
    assert load_models() == {}
    fixture = next(DEMO_MODELS.glob("*.yaml"))
    definition = yaml.safe_load(fixture.read_text(encoding="utf-8"))
    schema = definition["json_schema_path"]
    (tmp_path / schema).write_bytes((DEMO_MODELS / schema).read_bytes())
    (tmp_path / "model.yaml").write_text(yaml.safe_dump(definition), encoding="utf-8")
    assert get_model(definition["dataset_id"], definition["model_version"]).definition == definition
    (tmp_path / "duplicate.yaml").write_text(yaml.safe_dump(definition), encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate API model"):
        load_models()


def test_unregistered_retry_writes_same_parquet_batch(monkeypatch):
    monkeypatch.setenv("SOURCE_PROFILE_ID", "17")
    monkeypatch.setenv("AIRFLOW_RUN_ID", "portal_api__17__test")
    monkeypatch.setenv("SOURCE_API_URL", "https://partner.example/posts/1")
    monkeypatch.setenv("SOURCE_OPTIONS", "{}")
    monkeypatch.setattr(api_source_ingestion.HttpAdapter, "fetch_once", lambda self: {"id": 1, "title": "Example"})
    storage = Mock()
    monkeypatch.setattr("bronze_writer.get_s3_client", lambda: storage)

    api_source_ingestion.ingest_unregistered()
    api_source_ingestion.ingest_unregistered()

    first, retry = [call.kwargs for call in storage.put_object.call_args_list]
    assert first["Bucket"] == S3_BUCKET_NAME
    assert first["Key"] == retry["Key"]
    assert "/source_id=17/" in first["Key"]
    assert pd.read_parquet(BytesIO(first["Body"])).to_dict("records") == [{"id": 1, "title": "Example"}]


def test_unregistered_mixed_column_keeps_reversible_values(monkeypatch):
    monkeypatch.setenv("SOURCE_PROFILE_ID", "17")
    monkeypatch.setenv("AIRFLOW_RUN_ID", "mixed-types")
    monkeypatch.setenv("SOURCE_API_URL", "https://partner.example/posts")
    monkeypatch.setenv("SOURCE_OPTIONS", "{}")
    rows = [{"id": 1}, {"id": "second"}]
    monkeypatch.setattr(api_source_ingestion.HttpAdapter, "fetch_once", lambda self: rows)
    storage = Mock()
    monkeypatch.setattr("bronze_writer.get_s3_client", lambda: storage)
    api_source_ingestion.ingest_unregistered()
    parquet = pd.read_parquet(BytesIO(storage.put_object.call_args.kwargs["Body"]))
    assert [json.loads(value) for value in parquet["id"]] == [1, "second"]


@pytest.mark.parametrize("partner_field", ["studentId", "student_code"])
def test_source_mapping_uses_shared_model(monkeypatch, partner_field):
    monkeypatch.setattr(
        api_source_ingestion.HttpAdapter, "fetch_once", lambda self: {"results": [{partner_field: "S1"}]}
    )
    model = SimpleNamespace(dataset="school.students", schema_version="1", source_to_canonical={"student": "student_id"})
    result = api_source_ingestion.fetch_source(
        "https://partner.example/students", None,
        {"records_path": "results", "pagination_mode": "none", "field_mapping": {partner_field: "student_id"}},
        model=model,
    )
    assert result["data"] == [{"student": "S1"}]
    assert result["dataset"] == model.dataset


def test_configured_model_rejects_wrong_record_type_and_resolves_dbt(tmp_path, monkeypatch):
    from api_dataset_registry import get_dataset_config
    from api_ingestion import validate_contract
    from dbt_gold_contract import outputs

    fixture = DEMO_MODELS / "education.teaching_progress.yaml"
    definition = yaml.safe_load(fixture.read_text(encoding="utf-8"))
    schema = json.loads((DEMO_MODELS / definition["json_schema_path"]).read_text(encoding="utf-8"))
    dataset = "custom.progress"
    definition["dataset_id"] = dataset
    definition["gold_table"] = "lakehouse.gold.custom_progress"
    definition["dbt_selector"] = "fct_custom_progress"
    definition["dbt"]["outputs"] = {"custom_progress": "custom_alias"}
    schema["properties"]["dataset"]["const"] = dataset
    (tmp_path / definition["json_schema_path"]).write_text(json.dumps(schema), encoding="utf-8")
    (tmp_path / "model.yaml").write_text(yaml.safe_dump(definition), encoding="utf-8")
    monkeypatch.setenv("API_MODELS_DIR", str(tmp_path))
    config = get_dataset_config(dataset, definition["model_version"])
    record = {
        "record_id": "id-1", "unit_code": "unit", "unit_name": "Unit",
        "course_section_code": "section", "academic_year": "2026-2027",
        "semester": 1, "progress_percent": 50, "updated_at": "2026-11-27T01:00:00Z",
    }
    payload = {
        "dataset": dataset, "schema_version": config.schema_version, "source_system": "partner",
        "generated_at": "2026-11-27T01:00:00Z", "data": [record],
    }
    validate_contract(payload, config)
    record["semester"] = "invalid"
    with pytest.raises(ValueError, match="semester"):
        validate_contract(payload, config)
    assert set(outputs(dataset, "test-run", config.model_version)) == {"custom_progress"}


@pytest.mark.parametrize("cluster", ["spark", "k3s/spark"])
def test_spark_template_round_trips_source_options(cluster):
    root = Path(__file__).resolve().parents[3]
    path = root / "k8s" / cluster / "templates" / "spark-api-dataset-airflow.yaml"
    options = {"records_path": "result.items", "field_mapping": {"a": "b"}}
    template = Environment().from_string(path.read_text(encoding="utf-8"))
    rendered = template.render(
        params={"command": "ingest-unregistered", "dataset_id": None},
        dag_run=SimpleNamespace(conf={"source_id": 17, "dataset_id": None, "source_options": options}),
        run_id="test", ts_nodash="20261127T010000", ti=SimpleNamespace(try_number=1),
        var=SimpleNamespace(value={}),
    )
    app = yaml.safe_load(rendered)
    env = {entry["name"]: entry.get("value") for entry in app["spec"]["driver"]["env"]}
    assert yaml.safe_load(env["SOURCE_OPTIONS"]) == options
    assert env["SOURCE_PROFILE_ID"] == "17"
    assert app["spec"]["arguments"][2] == ""
