import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException, Response

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from api.routes import api_sources
from api.routes.api_sources import (
    ConfigureApiCredentialRequest,
    LoginAuthenticationRequest,
    SaveApiSourceRequest,
    _extract_token,
    _login_for_token,
    _persisted_metadata,
    configure_api_source_credentials,
    save_api_source,
)
from core.security import decrypt_secret, encrypt_secret
from db.models import ApiSource


def test_api_source_metadata_is_normalized_for_persistence():
    request = SaveApiSourceRequest(
        name="Learning Outcome",
        dataset_id="education.learning_outcomes",
        url="https://example.test/api",
        auth_type="none",
        metadata_info={
            "schema_version": "1.2",
            "source_system": "CTU IOC",
            "data_as_of": "2026-10-09",
            "pagination": {"page": 1, "limit": 100},
            "data": [{"must": "not be persisted"}],
        },
    )

    assert _persisted_metadata(request) == {
        "dataset_id": "education.learning_outcomes",
        "schema_version": "1.2",
        "source_system": "CTU IOC",
        "data_as_of": "2026-10-09",
        "pagination": {"page": 1, "limit": 100},
    }


def test_api_source_credential_is_encrypted_and_not_serialized():
    plaintext = "private-bearer-token"
    ciphertext = encrypt_secret(plaintext)
    source = ApiSource(
        id=1,
        name="Learning Outcome",
        dataset_id="education.learning_outcomes",
        url="https://example.test/api",
        auth_type="bearer",
        credential_ciphertext=ciphertext,
    )

    payload = source.to_dict()

    assert ciphertext != plaintext
    assert decrypt_secret(ciphertext) == plaintext
    assert payload["credential_configured"] is True
    assert "credential_ciphertext" not in payload


class _FakeQuery:
    def __init__(self, result):
        self.result = result

    def filter(self, *conditions):
        return self

    def first(self):
        return self.result


class _FakeSession:
    def __init__(self, existing=None):
        self.existing = existing
        self.added = []
        self.committed = False

    def query(self, model):
        return _FakeQuery(self.existing)

    def add(self, value):
        self.added.append(value)

    def commit(self):
        self.committed = True

    def refresh(self, value):
        value.id = value.id or 10


def test_saving_the_same_url_updates_metadata_and_preserves_stored_credential():
    ciphertext = encrypt_secret("existing-token")
    source = ApiSource(
        id=4,
        user_id=7,
        name="Old name",
        dataset_id="education.learning_outcomes",
        url="https://example.test/api",
        auth_type="bearer",
        credential_ciphertext=ciphertext,
        metadata_info={"schema_version": "1.0"},
    )
    db = _FakeSession(existing=source)
    response = Response(status_code=201)
    request = SaveApiSourceRequest(
        name="New name",
        dataset_id="education.learning_outcomes",
        url="https://example.test/api",
        auth_type="bearer",
        metadata_info={"schema_version": "2.0"},
    )

    result = save_api_source(
        request=request,
        response=response,
        current_user=SimpleNamespace(id=7),
        db=db,
    )

    assert response.status_code == 200
    assert db.committed is True
    assert db.added == []
    assert source.name == "New name"
    assert source.metadata_info["schema_version"] == "2.0"
    assert source.credential_ciphertext == ciphertext
    assert result["credential_configured"] is True


def test_nested_token_field_is_supported():
    assert _extract_token({"data": {"access_token": " token-value "}}, "data.access_token") == "token-value"
    assert _extract_token({"access_token": "token-value"}, "data.access_token") is None


def test_upstream_login_rejection_does_not_look_like_lakehouse_session_expiry(monkeypatch):
    upstream_response = SimpleNamespace(status_code=401)
    monkeypatch.setattr(api_sources.requests, "post", lambda *args, **kwargs: upstream_response)
    request = LoginAuthenticationRequest(
        login_url="https://example.test/auth/login",
        username="api-user",
        password="wrong-password",
    )

    with pytest.raises(HTTPException) as raised:
        _login_for_token(request)

    assert raised.value.status_code == 422
    assert "API đăng nhập từ chối xác thực" in raised.value.detail


def test_login_reauthentication_stores_token_but_never_password(monkeypatch):
    source = ApiSource(
        id=8,
        user_id=7,
        name="Teaching Progress",
        dataset_id="education.teaching_progress",
        url="https://example.test/api",
        auth_type="login",
    )
    db = _FakeSession(existing=source)
    login = LoginAuthenticationRequest(
        login_url="https://example.test/auth/login",
        username="api-user",
        password="never-store-this",
        token_field="data.token",
    )
    request = ConfigureApiCredentialRequest(auth_type="login", login=login)
    monkeypatch.setattr(api_sources, "_login_for_token", lambda value: "fresh-token")

    result = configure_api_source_credentials(
        source_id=8,
        request=request,
        current_user=SimpleNamespace(id=7),
        db=db,
    )

    assert db.committed is True
    assert decrypt_secret(source.credential_ciphertext) == "fresh-token"
    assert source.auth_config["username"] == "api-user"
    assert "password" not in source.auth_config
    assert "never-store-this" not in str(result)


def _airflow_response(code=200, **payload):
    return SimpleNamespace(status_code=code, json=lambda: payload, text='upstream-private-content')


@pytest.mark.parametrize('dag', api_sources.API_RUN_DAGS)
def test_trigger_pins_target_dag_and_keeps_credential_out_of_response(monkeypatch, dag):
    from unittest.mock import Mock
    source = ApiSource(id=3, user_id=7, dataset_id='education.learning_outcomes',
                       url='https://example.test/api', auth_type='bearer',
                       credential_ciphertext=encrypt_secret('stored-private-token'))
    post = Mock(return_value=_airflow_response(201, dag_run_id='portal-test', state='queued'))
    monkeypatch.setattr(api_sources, 'AIRFLOW_API_DAG_ID', dag)
    monkeypatch.setattr(api_sources.requests, 'post', post)
    result = api_sources.trigger_api_dataset_pipeline(source.dataset_id,
        api_sources.TriggerApiPipelineRequest(source_url=source.url),
        current_user=SimpleNamespace(id=7), db=_FakeSession(source))
    assert result['dag_id'] == dag
    assert '/dags/' + dag + '/dagRuns' in post.call_args.args[0]
    conf = post.call_args.kwargs['json']['conf']
    assert conf['source_api_key'] == 'stored-private-token'
    assert conf['dataset_id'] == source.dataset_id
    assert (conf.get('input_type') == 'registered_api') == (dag == 'universal_lakehouse_pipeline')
    assert 'stored-private-token' not in str(result)


def test_trigger_missing_source_never_calls_airflow(monkeypatch):
    from unittest.mock import Mock
    post = Mock()
    monkeypatch.setattr(api_sources.requests, 'post', post)
    with pytest.raises(HTTPException) as error:
        api_sources.trigger_api_dataset_pipeline('education.learning_outcomes',
            api_sources.TriggerApiPipelineRequest(source_url='https://example.test/api'),
            current_user=SimpleNamespace(id=7), db=_FakeSession())
    assert error.value.status_code == 404
    post.assert_not_called()


@pytest.mark.parametrize('dag,no_change', [('universal_lakehouse_pipeline', True),
    ('universal_lakehouse_pipeline', False), ('api_dataset_pipeline', True), ('api_dataset_pipeline', False)])
def test_poll_pinned_dag_outcome_and_no_conf_or_secret_leak(monkeypatch, dag, no_change):
    from unittest.mock import Mock
    prefix = 'api_flow.' if dag == 'universal_lakehouse_pipeline' else ''
    task = (prefix + 'no_change' if prefix else 'ingest_bronze') if no_change else prefix + 'publish_gold'
    state = 'skipped' if no_change and not prefix else 'success'
    get = Mock(side_effect=[_airflow_response(state='success', conf={'source_api_key': 'private'}),
                           _airflow_response(task_instances=[{'task_id': task, 'state': state}])])
    monkeypatch.setattr(api_sources.requests, 'get', get)
    result = api_sources.get_api_dataset_pipeline_status('manual:a/b', dag_id=dag,
                                                        current_user=SimpleNamespace(id=7))
    assert result['dag_id'] == dag
    assert result['outcome'] == ('NO_CHANGE' if no_change else 'COMMITTED')
    assert len(get.call_args_list) == 2
    assert all('/dags/' + dag + '/' in c.args[0] for c in get.call_args_list)
    assert 'manual%3Aa%2Fb' in get.call_args_list[0].args[0]
    assert 'private' not in str(result)


@pytest.mark.parametrize('states,expected', [
    ({'api_flow.dbt_publish_gold':'success'}, 'COMMITTED'),
    ({'api_flow.publish_gold':'success'}, 'COMMITTED'),
    ({'api_flow.publish_gold':'success','api_flow.dbt_publish_gold':'failed'}, None),
])
def test_poll_supports_new_dbt_task_ids_and_old_history(monkeypatch,states,expected):
    from unittest.mock import Mock
    monkeypatch.setattr(api_sources.requests,'get',Mock(side_effect=[
        _airflow_response(state='success'),
        _airflow_response(task_instances=[{'task_id':name,'state':state} for name,state in states.items()])]))
    result=api_sources.get_api_dataset_pipeline_status('manual:rename',
        dag_id='universal_lakehouse_pipeline',current_user=SimpleNamespace(id=7))
    assert result['outcome']==expected


def test_old_client_finds_historical_run_after_configuration_changes(monkeypatch):
    from unittest.mock import Mock
    get = Mock(side_effect=[_airflow_response(404), _airflow_response(state='success'),
                           _airflow_response(task_instances=[])])
    monkeypatch.setattr(api_sources.requests, 'get', get)
    result = api_sources.get_api_dataset_pipeline_status('old-run', current_user=SimpleNamespace(id=7))
    assert result['dag_id'] == 'api_dataset_pipeline'
    assert '/api_dataset_pipeline/dagRuns/old-run/taskInstances' in get.call_args.args[0]


@pytest.mark.parametrize('responses,code', [([404, 404], 404), ([200, 200], 409), ([503], 502)])
def test_unpinned_poll_fails_closed_on_missing_ambiguous_or_unavailable_run(monkeypatch, responses, code):
    from unittest.mock import Mock
    get = Mock(side_effect=[_airflow_response(status, state='success') for status in responses])
    monkeypatch.setattr(api_sources.requests, 'get', get)
    with pytest.raises(HTTPException) as error:
        api_sources.get_api_dataset_pipeline_status('run', current_user=SimpleNamespace(id=7))
    assert error.value.status_code == code


def test_pinned_missing_run_does_not_fall_back_to_other_dag(monkeypatch):
    from unittest.mock import Mock
    get = Mock(return_value=_airflow_response(404))
    monkeypatch.setattr(api_sources.requests, 'get', get)
    with pytest.raises(HTTPException) as error:
        api_sources.get_api_dataset_pipeline_status('run', dag_id='universal_lakehouse_pipeline')
    assert error.value.status_code == 404
    get.assert_called_once()


def test_poll_task_api_failure_is_not_reported_as_success(monkeypatch):
    from unittest.mock import Mock
    monkeypatch.setattr(api_sources.requests, 'get', Mock(side_effect=[
        _airflow_response(state='success'), _airflow_response(503)]))
    with pytest.raises(HTTPException) as error:
        api_sources.get_api_dataset_pipeline_status('run', dag_id='universal_lakehouse_pipeline')
    assert error.value.status_code == 502


def test_invalid_poll_dag_rejected_before_network(monkeypatch):
    from unittest.mock import Mock
    get = Mock()
    monkeypatch.setattr(api_sources.requests, 'get', get)
    with pytest.raises(HTTPException) as error:
        api_sources.get_api_dataset_pipeline_status('run', dag_id='other_dag')
    assert error.value.status_code == 422
    get.assert_not_called()


def test_failed_run_with_no_change_task_is_not_reported_as_no_change(monkeypatch):
    from unittest.mock import Mock
    monkeypatch.setattr(api_sources.requests, 'get', Mock(side_effect=[
        _airflow_response(state='failed'), _airflow_response(task_instances=[
            {'task_id': 'api_flow.no_change', 'state': 'success'}])]))
    result = api_sources.get_api_dataset_pipeline_status('run', dag_id='universal_lakehouse_pipeline')
    assert result['state'] == 'failed'
    assert result['outcome'] is None


def test_airflow_trigger_rejection_does_not_echo_private_upstream_body(monkeypatch):
    from unittest.mock import Mock
    source = ApiSource(id=3, user_id=7, dataset_id='education.learning_outcomes',
                       url='https://example.test/api', auth_type='none')
    monkeypatch.setattr(api_sources.requests, 'post', Mock(return_value=_airflow_response(400)))
    with pytest.raises(HTTPException) as error:
        api_sources.trigger_api_dataset_pipeline(source.dataset_id,
            api_sources.TriggerApiPipelineRequest(source_url=source.url),
            current_user=SimpleNamespace(id=7), db=_FakeSession(source))
    assert error.value.status_code == 502
    assert 'upstream-private-content' not in error.value.detail


def test_frontend_stage_mapping_uses_real_function_without_browser():
    """Exercise the actual UI stage classifier using Node; no copied implementation."""
    import json
    import subprocess
    source = (Path(__file__).resolve().parents[1] / 'frontend/src/pages/ApiConnection.jsx').read_text(encoding='utf-8')
    start = source.index('  function pipelineTaskState(index) {')
    end = source.index('\n\n  return (', start)
    function = source[start:end].strip()
    script = "const assert = require('node:assert/strict');\nlet pipeline;\n" + function + "\n"
    cases = [
        ({'tasks': [{'task_id': 'api_flow.prepare_gold', 'state': 'running'}]}, 2, 'running'),
        ({'tasks': [{'task_id': 'api_flow.dbt_prepare_gold', 'state': 'running'}]}, 2, 'running'),
        ({'tasks': [{'task_id': 'api_flow.dbt_process_gold', 'state': 'running'}]}, 2, 'running'),
        ({'tasks': [{'task_id': 'api_flow.dbt_validate_gold', 'state': 'failed'}]}, 2, 'failed'),
        ({'tasks': [{'task_id': 'api_flow.dbt_publish_gold', 'state': 'upstream_failed'}]}, 2, 'failed'),
        ({'tasks': [{'task_id': 'api_flow.dbt_' + name + '_gold', 'state':'success'}
                    for name in ('prepare','process','validate','publish')]}, 2, 'success'),
        ({'tasks': [{'task_id': 'api_flow.publish_gold', 'state': 'failed'}]}, 2, 'failed'),
        ({'tasks': [{'task_id': 'join_and_smoke_test', 'state': 'success'},
                    {'task_id': 'auto_provision_superset', 'state': 'success'}]}, 3, 'success'),
        ({'tasks': [{'task_id': 'join_and_smoke_test', 'state': 'failed'}]}, 3, 'failed'),
        ({'tasks': [{'task_id': 'join_and_smoke_test', 'state': 'success'},
                    {'task_id': 'auto_provision_superset', 'state': 'success'}], 'outcome': 'NO_CHANGE'}, 3, 'success'),
        ({'tasks': [{'task_id': 'ingest_bronze', 'state': 'skipped'}], 'outcome': 'NO_CHANGE'}, 0, 'success'),
        ({'tasks': [], 'outcome': 'NO_CHANGE'}, 2, 'skipped'),
        ({'tasks': [{'task_id': 'api_flow.validate_gold', 'state': 'skipped'}]}, 2, 'waiting'),
    ]
    for pipeline, index, expected in cases:
        script += 'pipeline = ' + json.dumps(pipeline) + '; assert.equal(pipelineTaskState(' + str(index) + '), ' + json.dumps(expected) + ');\n'
    subprocess.run(['node', '-'], input=script, text=True, capture_output=True, check=True, timeout=30)



@pytest.mark.parametrize('enabled,owner',[(False,'api'),(True,'document'),(False,'')])
def test_kpi_trigger_stays_disabled_without_explicit_api_ownership(monkeypatch,enabled,owner):
    from unittest.mock import Mock
    monkeypatch.setattr(api_sources,'KPI_API_ENABLED',enabled)
    monkeypatch.setattr(api_sources,'KPI_SOURCE_OWNER',owner)
    monkeypatch.setitem(api_sources.DEMO_SCENARIOS,'kpi.cusc',{'dashboard_slug':'kpi-cusc-api'})
    post=Mock();monkeypatch.setattr(api_sources.requests,'post',post)
    with pytest.raises(HTTPException) as error:
        api_sources.trigger_api_dataset_pipeline('kpi.cusc',api_sources.TriggerApiPipelineRequest(source_url='http://mock/api/v1/kpi/cusc'),current_user=SimpleNamespace(id=7),db=Mock())
    assert error.value.status_code==503
    post.assert_not_called()


@pytest.mark.parametrize('encoding',['object','json','python'])
@pytest.mark.parametrize('verified',[False,True])
def test_kpi_poll_only_exposes_dashboard_after_verified_provision(monkeypatch,verified,encoding):
    from unittest.mock import Mock
    import json
    value={'dataset_id':'kpi.cusc','dashboard_slug':'kpi-cusc-api','imported':True,'dashboard_verified':verified}
    if encoding=='json':value=json.dumps(value)
    elif encoding=='python':value=repr(value)
    monkeypatch.setattr(api_sources.requests,'get',Mock(side_effect=[
        _airflow_response(state='success'),
        _airflow_response(task_instances=[{'task_id':'api_flow.publish_gold','state':'success'}]),
        _airflow_response(value=value)]))
    result=api_sources.get_api_dataset_pipeline_status('portal_api__cusc__unit',dag_id='universal_lakehouse_pipeline',current_user=SimpleNamespace(id=7))
    assert result['outcome']=='COMMITTED'
    assert result['dashboard_ready'] is verified
    assert result['dashboard_slug']==('kpi-cusc-api' if verified else None)


def test_kpi_failed_run_never_claims_dashboard_success(monkeypatch):
    from unittest.mock import Mock
    get=Mock(side_effect=[_airflow_response(state='failed'),_airflow_response(task_instances=[])])
    monkeypatch.setattr(api_sources.requests,'get',get)
    result=api_sources.get_api_dataset_pipeline_status('portal_api__cusc__failed',dag_id='universal_lakehouse_pipeline',current_user=SimpleNamespace(id=7))
    assert result.get('dashboard_ready') is not True
    assert result['outcome'] is None
    assert get.call_count==2
