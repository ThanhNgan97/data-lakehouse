import json
import sys
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from api import model_release, model_sampling
from api.dependencies import get_current_user
from api.routes import api_model_drafts as drafts
from lakehouse.api_models import bundle_checksum


@pytest.fixture
def client(monkeypatch, tmp_path):
    monkeypatch.delenv("API_MODELS_DIR", raising=False)
    engine = create_engine(f"sqlite:///{tmp_path / 'draft.sqlite'}", connect_args={"check_same_thread": False})
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE api_model_drafts (id INTEGER PRIMARY KEY, user_id INTEGER, "
            "dataset_id TEXT, base_version TEXT, proposed_version TEXT, revision INTEGER, "
            "configuration JSON, created_at DATETIME DEFAULT CURRENT_TIMESTAMP, "
            "updated_at DATETIME DEFAULT CURRENT_TIMESTAMP)"
        ))
        connection.execute(text(
            "CREATE TABLE api_sources (id INTEGER PRIMARY KEY, user_id INTEGER, name TEXT, dataset_id TEXT, "
            "model_version TEXT, url TEXT, description TEXT, auth_type TEXT, auth_config JSON, metadata_info JSON, "
            "credential_ciphertext TEXT, dashboard_slug TEXT, status TEXT, created_at DATETIME, updated_at DATETIME)"
        ))
        connection.execute(text(
            "INSERT INTO api_sources (id, user_id, name, url, auth_type) "
            "VALUES (99, 1, 'Fixture', 'https://fixture.example/records', 'none')"
        ))
        connection.execute(text(
            "CREATE TABLE api_model_draft_checks (id INTEGER PRIMARY KEY, draft_id INTEGER, revision INTEGER,"
            "checksum TEXT, report JSON, created_at DATETIME DEFAULT CURRENT_TIMESTAMP)"
        ))
        connection.execute(text(
            "CREATE TABLE api_model_releases (id INTEGER PRIMARY KEY, draft_id INTEGER, revision INTEGER,"
            "dataset_id TEXT, model_version TEXT, checksum TEXT, artifact JSON, status TEXT, git_commit TEXT,"
            "created_at DATETIME DEFAULT CURRENT_TIMESTAMP, UNIQUE(dataset_id, model_version))"
        ))
    session_factory = sessionmaker(bind=engine)

    def test_db():
        with session_factory() as session:
            yield session

    app = FastAPI()
    app.include_router(drafts.router)
    account = SimpleNamespace(id=1, role="admin")
    app.dependency_overrides[get_current_user] = lambda: account
    app.dependency_overrides[drafts.get_db] = test_db
    with TestClient(app) as test_client:
        yield test_client, account
    engine.dispose()


def test_draft_revision_owner_and_no_secrets(client):
    http, account = client
    route = "/admin/api-models/drafts"
    account.role = "user"
    assert http.get(route).status_code == 403
    account.role = "admin"
    payload = {"dataset_id": "education.fixture", "configuration": {"layer": "bronze"}}
    rejected = http.post(route, json={**payload, "configuration": {"token": "fixture-secret"}})
    assert rejected.status_code == 422
    assert "fixture-secret" not in rejected.text
    created = http.post(route, json=payload)
    assert created.status_code == 201, created.text
    saved = created.json()
    detail = f"{route}/{saved['id']}"
    assert saved["revision"] == 1
    assert http.get(route).json()[0]["id"] == saved["id"]
    changed = {**payload, "proposed_version": "1.0.0", "revision": saved["revision"]}
    assert http.patch(detail, json=changed).json()["revision"] == 2
    assert http.patch(detail, json=changed).status_code == 409
    account.id = 2
    assert http.get(route).json() == []
    assert http.get(detail).status_code == 404
    assert http.patch(detail, json=changed).status_code == 404
    assert http.post("/admin/api-models/draft-sample", json={"source_id": 99}).status_code == 404


def test_temporary_sample_is_admin_only_and_read_only(client, monkeypatch):
    http, account = client
    api = "/admin/api-models"
    connection = {"url": "https://fixture.example/temporary", "bearer_token": "fixture-secret"}
    body = {"connection": connection}
    account.role = "user"
    assert http.post(api + "/draft-sample", json=body).status_code == 403
    account.role = "admin"
    calls = []
    monkeypatch.setattr(drafts, "claim_sample_slot", lambda uid: calls.append(uid))
    monkeypatch.setattr(drafts, "sample_source", lambda *args: calls.append(args) or {"sample": []})
    response = http.post(api + "/draft-sample", json=body)
    assert response.json() == {"sample": []}
    assert calls == [1, (connection["url"], "fixture-secret", "none", None)]
    assert http.get(api + "/drafts").json() == []
    assert http.post(api + "/draft-sample", json={**body, "source_id": 99}).status_code == 422
    assert http.post(api + "/drafts", json={"configuration": body}).status_code == 422


def test_sampling_path_choice_with_redaction():
    payload = {"data": [{"score": 1, "secret": "private-fixture", "missing": None},
                        {"score": "2", "secret": "private-fixture", "missing": None}],
               "another": []}
    assert model_sampling.describe_sample([payload], None)["paths"] == ["data", "another"]
    result = model_sampling.describe_sample([payload], "data")
    assert result["row_count"] == 2
    assert "private-fixture" not in json.dumps(result)
    assert {field["name"]: field["observed_type"] for field in result["fields"]} == {
        "score": "mixed", "secret": "string", "missing": "null-only",
    }
    assert model_sampling.describe_sample([{"data": []}], "data")["fields"] == []
    with pytest.raises(HTTPException, match="cùng một trang"):
        model_sampling.describe_sample([payload, payload], "data")


def test_preview_origin_preserves_explicit_pins(monkeypatch):
    monkeypatch.setattr(model_sampling.socket, "getaddrinfo", lambda *a, **kw: pytest.fail("Unexpected DNS"))
    monkeypatch.setenv("API_MODEL_PREVIEW_ORIGINS",
                       '{"https://fixture.example":"192.0.2.12","http://metadata.example":"169.254.169.254"}')
    pool, _, host = model_sampling._connection("https://fixture.example/v1?limit=5")
    assert pool.host == "192.0.2.12" and host == "fixture.example"
    assert pool.assert_hostname == "fixture.example"
    pool.close()
    for url in ["http://another.example/", "https://localhost/",
                "https://user:pass@fixture.example/", "http://metadata.example/"]:
        with pytest.raises(HTTPException) as failure:
            model_sampling._connection(url)
        assert failure.value.status_code == 403


def test_preview_public_https_pins_dns_and_verifies_hostname(monkeypatch):
    monkeypatch.delenv("API_MODEL_PREVIEW_ORIGINS", raising=False)
    calls = []

    def resolve(host, port, **kwargs):
        calls.append(host)
        return [(2, 1, 6, "", ("1.1.1.1", 0)), (10, 1, 6, "", ("2606:4700:4700::1111", 0, 0, 0))]

    monkeypatch.setattr(model_sampling.socket, "getaddrinfo", resolve)
    pool, _, authority = model_sampling._connection("https://api.example:8443/data")
    assert calls == ["api.example."]
    assert pool.host == "1.1.1.1" and pool.port == 8443
    assert authority == "api.example:8443"
    assert pool.assert_hostname == pool.conn_kw["server_hostname"] == "api.example"
    pool.close()


@pytest.mark.parametrize("address", [
    "127.0.0.1", "10.0.0.1", "172.16.1.1", "192.168.0.1", "100.64.0.1", "169.254.169.254",
    "168.63.129.16", "0.0.0.0", "224.0.0.1", "::1", "fe80::1", "fd00::1", "::ffff:127.0.0.1",
    "64:ff9b::a00:1", "2002:7f00:1::", "ff02::1",
])
def test_preview_blocks_nonpublic_literals_and_mixed_dns(monkeypatch, address):
    monkeypatch.setenv("API_MODEL_PREVIEW_ORIGINS", "")
    monkeypatch.setattr(model_sampling.socket, "getaddrinfo", lambda *a, **kw: [
        (2, 1, 6, "", ("1.1.1.1", 0)), (2, 1, 6, "", (address, 0)),
    ])
    literal = f"[{address}]" if ":" in address else address
    for host in (literal, "api.example"):
        with pytest.raises(HTTPException) as failure:
            model_sampling._connection(f"https://{host}/records")
        assert failure.value.status_code == 403


def test_cursor_loop_rejected_without_fetching_third_page(monkeypatch):
    monkeypatch.setenv("API_MODEL_PREVIEW_ORIGINS", '{"https://fixture.example":"192.0.2.12"}')
    queries = []

    def page(_pool, _parts, _authority, _token, paging, _deadline):
        queries.append(paging)
        return {"data": [{"id": len(queries)}], "pagination": {"has_more": True, "next_cursor": "fixture"}}

    monkeypatch.setattr(model_sampling, "fetch_page", page)
    with pytest.raises(HTTPException) as failure:
        model_sampling.sample_source("https://fixture.example/records", None, "cursor", "data")
    assert failure.value.status_code == 422
    assert [params["cursor"] for params in queries] == [None, "fixture"]


@pytest.mark.parametrize("response_status,body,expected", [
    (302, b"", 502),
    (401, b"", 422),
    (200, b"x" * (model_sampling.MAX_BYTES + 1), 422),
    (200, b"{", 422),
], ids=["redirect", "unauthorized", "oversized", "invalid-json"])
def test_bounded_fetch_never_follows_redirects(response_status, body, expected):
    from io import BytesIO
    from time import monotonic

    class Response(BytesIO):
        headers = {}
        status = response_status

        def read1(self, amount, decode_content=False):
            return self.read(amount)

        def release_conn(self):
            pass

    def open_fixture(method, path, **kwargs):
        assert method == "GET"
        assert path == "/records"
        assert kwargs["redirect"] is False and kwargs["retries"] is False
        return Response(body)

    with pytest.raises(HTTPException) as failure:
        model_sampling.fetch_page(SimpleNamespace(urlopen=open_fixture),
                                  urlsplit("https://fixture.example/records"), "fixture.example",
                                  None, {}, monotonic() + 2)
    assert failure.value.status_code == expected


def test_bronze_and_silver_gold_contracts():
    bronze = drafts.DraftPayload(configuration={"source_id": 3})
    assert drafts.build_preview(bronze, {})["errors"] == []
    assert drafts.build_preview(bronze, {})["yaml"] is None
    payload = {
        "dataset_id": "education.fixture", "proposed_version": "1.0.0",
        "configuration": {
            "source_id": 3, "layer": "silver", "record_id_field": "record_id",
            "updated_at_field": "updated_at", "business_key": "record_id",
            "fields": [
                {"source": name, "target": name, "spark_type": field_type, "included": True,
                 "required": True, "nullable": False}
                for name, field_type in [("record_id", "string"), ("updated_at", "timestamp")]
            ],
        },
    }
    payload["configuration"]["fields"].append({"source": "excluded", "required": True, "included": False})
    silver = drafts.build_preview(drafts.DraftPayload(**payload), {})
    items = silver["json_schema"]["properties"]["data"]["items"]
    assert "excluded" not in items["properties"] and "excluded" not in items["required"]
    assert silver["errors"] == []
    assert silver["destination"] == "lakehouse.silver.education_fixture"
    assert "silver_processor" in silver["yaml"]
    assert silver["missing"]
    payload["configuration"]["layer"] = "gold"
    gold = drafts.build_preview(drafts.DraftPayload(**payload), {})
    assert gold["yaml"] is None and gold["missing"] and gold["templates"] == []
    payload["configuration"]["fields"][1]["target"] = "record_id"
    assert drafts.build_preview(drafts.DraftPayload(**payload), {})["errors"]


def test_gold_preview_reuses_published_ctdmh_template(monkeypatch):
    from lakehouse.api_models import load_models

    definitions = Path(__file__).resolve().parents[1] / "lakehouse/api_models/definitions"
    monkeypatch.setenv("API_MODELS_DIR", str(definitions))
    registry = load_models()
    existing = registry[("education.ctdmh", "1.0.0")].definition
    config = {
        "source_id": 3, "layer": "gold", "gold_template_version": "1.0.0",
        "record_id_field": existing["record_id_field"],
        "updated_at_field": existing["source_updated_at_field"],
        "business_key": existing["business_key"][0],
        "fields": [
            {"source": field["name"], "target": existing["source_to_canonical"][field["name"]],
             "spark_type": field["type"], "included": True, "nullable": field["nullable"],
             "required": not field["nullable"]}
            for field in existing["fields"]
        ],
    }
    preview = drafts.build_preview(drafts.DraftPayload(
        dataset_id="education.ctdmh", proposed_version="1.1.0", configuration=config,
    ), registry)
    assert preview["errors"] == [] and preview["missing"] == []
    assert preview["destination"] == existing["gold_table"]
    assert "fct_ctdmh" in preview["yaml"]
    assert preview["json_schema"] == json.loads((definitions / existing["json_schema_path"]).read_text(encoding="utf-8"))


@pytest.mark.parametrize("temporary", [True, False])
def test_release_retry_and_apply_do_not_write_on_failure(client, monkeypatch, tmp_path, temporary):
    import shutil
    import yaml

    http, account = client
    definitions = Path(__file__).resolve().parents[1] / "lakehouse/api_models/definitions"
    registry_path = tmp_path / "definitions"
    registry_path.mkdir()
    for name in ["education.ctdmh.yaml", "ctdmh.schema.json"]:
        shutil.copyfile(definitions / name, registry_path / name)
    monkeypatch.setenv("API_MODELS_DIR", str(registry_path))
    registry = drafts._admin_registry()
    definition = registry[("education.ctdmh", "1.0.0")].definition
    configuration = {
        "source_id": 99, "layer": "gold", "records_path": "data", "gold_template_version": "1.0.0",
        "record_id_field": "record_id", "updated_at_field": "updated_at", "business_key": "record_id",
        "fields": [
            {"source": field["name"], "target": definition["source_to_canonical"][field["name"]],
             "spark_type": field["type"], "included": True, "required": not field["nullable"], "nullable": field["nullable"]}
            for field in definition["fields"]
        ],
    }
    api = "/admin/api-models"
    if temporary:
        configuration.pop("source_id")
    payload = {"dataset_id": "education.ctdmh", "proposed_version": "1.1.0", "configuration": configuration}
    saved = http.post(api + "/drafts", json=payload).json()
    path = f"{api}/drafts/{saved['id']}"
    monkeypatch.setattr(drafts, "claim_sample_slot", lambda _: None)
    schema = json.loads((registry_path / "ctdmh.schema.json").read_text(encoding="utf-8"))
    fixture_row = dict.fromkeys(schema["properties"]["data"]["items"]["required"])
    fixture_row.update(record_id="A", updated_at="2026-01-01T00:00:00Z")
    monkeypatch.setattr(drafts, "sample_source", lambda *args, inspect_rows: {
        "validation": inspect_rows([fixture_row]),
        "sample": [{"record_id": "•••"}],
    })
    check_body = {"revision": 1}
    if temporary:
        assert http.post(path + "/checks", json=check_body).status_code == 422
        check_body["connection"] = {"url": "https://temporary.example", "bearer_token": "fixture-secret"}
    check = http.post(path + "/checks", json=check_body)
    for secret in ("temporary.example", "fixture-secret"):
        assert secret not in http.get(path).text + http.get(path + "/checks").text
    assert check.status_code == 201 and check.json()["report"]["status"] == "passed", check.text
    assert http.post(path + "/release", json={"revision": 1}).status_code == 503
    monkeypatch.setattr(drafts, "deployment_configured", lambda: True)

    def pending(release):
        raise HTTPException(502, "Fixture unavailable")

    monkeypatch.setattr(drafts, "submit_deployment", pending)
    assert http.post(path + "/release", json={"revision": 1}).status_code == 502
    pending_id = http.get(path + "/checks").json()["release"]["id"]

    def deploy(release):
        artifact = release.artifact
        assert "fixture-secret" not in str(artifact) and "temporary.example" not in str(artifact)
        model = artifact["definition"]
        (registry_path / "education.ctdmh.1.1.0.yaml").write_text(yaml.safe_dump(model), encoding="utf-8")
        (registry_path / model["json_schema_path"]).write_text(json.dumps(artifact["schema"]), encoding="utf-8")
        return "a" * 40

    monkeypatch.setattr(drafts, "submit_deployment", deploy)
    released = http.post(path + "/release", json={"revision": 1}).json()
    assert released["id"] == pending_id and released["status"] == "published"
    assert http.post(path + "/release", json={"revision": 1}).json() == released
    apply_path = f"{api}/releases/{pending_id}/apply"
    request = {"source_id": 99, "expected_dataset": None, "expected_version": None}
    if temporary:
        assert http.post(apply_path, json=request).status_code == 409
        return
    monkeypatch.setattr(drafts, "_assert_api_source_idle", lambda _: pending(None))
    assert http.post(apply_path, json=request).status_code == 502
    monkeypatch.setattr(drafts, "_assert_api_source_idle", lambda _: None)
    applied = http.post(apply_path, json=request)
    assert applied.json() == {"source_id": 99, "dataset_id": "education.ctdmh",
                              "model_version": "1.1.0", "sync_started": False}
    assert http.post(apply_path, json=request).status_code == 409
    account.id = 2
    assert http.post(apply_path, json=request).status_code == 404


def test_schema_diff_preserves_missing_and_can_start_next_draft(client, monkeypatch):
    http, _ = client
    definitions = Path(__file__).resolve().parents[1] / "lakehouse/api_models/definitions"
    monkeypatch.setenv("API_MODELS_DIR", str(definitions))
    # Set only the fixture's source binding.
    override = http.app.dependency_overrides[drafts.get_db]
    with next(override()) as session:
        session.execute(text(
            "UPDATE api_sources SET dataset_id='education.ctdmh', model_version='1.0.0' WHERE id=99"
        ))
        session.commit()
    monkeypatch.setattr(drafts, "claim_sample_slot", lambda _: None)
    monkeypatch.setattr(drafts, "sample_source", lambda *args: {
        "row_count": 2, "fields": [{"name": "F_MAMH", "observed_type": "integer"},
                                   {"name": "F_TENMHE", "observed_type": "string"}],
    })
    api = "/admin/api-models/sources/99"
    diff = http.post(api + "/schema-diff", json={"source_id": 99})
    assert diff.status_code == 200
    fields = {item["field"]: item["difference"] for item in diff.json()["fields"]}
    assert fields["F_MAMH"] == "type" and fields["F_TENMHVN"] == "missing" and fields["F_TENMHE"] == "added"
    draft = http.post(api + "/evolution-draft",
                      json={"expected_dataset": "education.ctdmh", "expected_version": "1.0.0", "proposed_version": "1.1.0"})
    assert draft.status_code == 201
    assert draft.json()["base_version"] == "1.0.0"
    assert any(field["source"] == "F_TENMHVN" for field in draft.json()["configuration"]["fields"])


def test_worker_no_ready_receipt_without_matching_runtime(monkeypatch):
    definition = {"gold_table": "lakehouse.gold.fixture"}
    checksum = bundle_checksum(definition, {})
    release = SimpleNamespace(dataset_id="education.fixture", model_version="1.0.0", checksum=checksum,
                              artifact={"definition": definition, "schema": {}})
    monkeypatch.setenv("API_MODEL_DEPLOY_URL", "https://worker.example/deploy")
    monkeypatch.setenv("API_MODEL_DEPLOY_TOKEN", "fixture-only")
    runtimes = dict.fromkeys(["backend", "airflow", "spark", "gx"], checksum)
    monkeypatch.setattr(model_release.requests, "post", lambda *args, **kwargs: SimpleNamespace(
        status_code=200, json=lambda: {"checksum": checksum, "commit": "a" * 40, "runtimes": runtimes},
    ))
    with pytest.raises(HTTPException, match="Chưa xác nhận"):
        model_release.submit_deployment(release)
    runtimes["dbt"] = checksum
    monkeypatch.setattr(model_release, "get_model", lambda *args: SimpleNamespace())
    monkeypatch.setattr(model_release, "model_checksum", lambda _: checksum)
    assert model_release.submit_deployment(release) == "a" * 40


def test_git_worker_idempotence_with_local_remote(tmp_path):
    import subprocess
    from api.model_deploy_worker import DeploymentRequest, publish_bundle

    remote = tmp_path / "remote.git"
    checkout = tmp_path / "checkout"
    subprocess.run(["git", "init", "--bare", str(remote)], check=True, capture_output=True)
    subprocess.run(["git", "init", "-b", "fixture", str(checkout)], check=True, capture_output=True)

    def git(*args):
        return subprocess.run(["git", "-C", str(checkout), *args], check=True, capture_output=True, text=True).stdout.strip()

    git("config", "user.name", "Fixture")
    git("config", "user.email", "fixture@example.invalid")
    git("commit", "--allow-empty", "-m", "Baseline")
    git("remote", "add", "origin", str(remote))
    git("push", "-u", "origin", "fixture")
    (checkout / "lakehouse/api_models/definitions").mkdir(parents=True)
    definition = {"dataset_id": "education.fixture", "model_version": "1.0.0",
                  "json_schema_path": "education.fixture.1.0.0.schema.json", "portal_release": True}
    schema = {"type": "object"}
    checksum = bundle_checksum(definition, schema)
    request = DeploymentRequest(dataset_id="education.fixture", model_version="1.0.0", checksum=checksum,
                                artifact={"definition": definition, "schema": schema})
    failed_hook = [sys.executable, "-c", "print('{}')"]
    with pytest.raises(HTTPException, match="chưa được xác nhận"):
        publish_bundle(request, checkout, "fixture", failed_hook)
    first_commit = git("rev-parse", "HEAD")
    hook = [sys.executable, "-c",
            "import json,sys; p=json.load(sys.stdin); print(json.dumps(dict.fromkeys(p['runtimes'],p['checksum'])))"]
    receipt = publish_bundle(request, checkout, "fixture", hook)
    assert receipt["commit"] == first_commit
    assert git("rev-list", "--count", "HEAD") == "2"
    schema["type"] = "array"
    with pytest.raises(HTTPException) as failure:
        publish_bundle(request.model_copy(update={"artifact": {"definition": definition, "schema": schema},
                                                 "checksum": bundle_checksum(definition, schema)}),
                       checkout, "fixture", hook)
    assert failure.value.status_code == 409
