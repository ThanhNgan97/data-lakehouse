import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator, ShortCircuitOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import (
    SparkKubernetesOperator,
)


SPARK_DIR = "/opt/airflow/spark"

if SPARK_DIR not in sys.path:
    sys.path.insert(0, SPARK_DIR)

from api_dataset_registry import MODEL_VERSION, get_dataset_config
from api_dataset_orchestration import command_api_preflight


default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}


COMMON_ENV = {
    "DATASET_ID": (
        "{{ dag_run.conf.get('dataset_id', '') "
        "if dag_run else '' }}"
    ),
    "API_MODEL_VERSION": "{{ dag_run.conf.get('model_version') or '' if dag_run else '' }}",
    "API_MODEL_CHECKSUM": "{{ dag_run.conf.get('model_checksum') or '' if dag_run else '' }}",
    "SOURCE_CHECKPOINT_ID": "{{ dag_run.conf.get('source_checkpoint_id') or '' if dag_run else '' }}",
    "AIRFLOW_RUN_ID": "{{ run_id }}",
    "SOURCE_API_URL": (
        "{{ dag_run.conf.get('source_api_url', '') "
        "if dag_run else '' }}"
    ),
    "SOURCE_API_KEY": (
        "{{ dag_run.conf.get('source_api_key', '') "
        "if dag_run else '' }}"
    ),
}


def runner_command(command: str) -> str:
    return (
        "cd /opt/airflow/spark && "
        "python api_dataset_orchestration.py "
        f"{command} "
        '--dataset-id "$DATASET_ID" '
        '--run-id "$AIRFLOW_RUN_ID"'
    )


def api_preflight_should_continue(**context) -> bool:
    dag_run = context.get("dag_run")
    conf = dag_run.conf if dag_run and dag_run.conf else {}
    dataset_id = conf.get("dataset_id") or context["params"].get("dataset_id")
    config = get_dataset_config(dataset_id, conf.get("model_version"))
    version_token = MODEL_VERSION.set(conf.get("model_version"))
    try:
        result = command_api_preflight(
            config,
            context["run_id"],
            source_url_override=conf.get("source_api_url", ""),
            source_api_key_override=conf.get("source_api_key") if conf.get("source_id") else conf.get("source_api_key") or None,
            source_options=conf.get("source_options"),
            source_checkpoint_id=conf.get("source_checkpoint_id"),
        )
    finally:
        MODEL_VERSION.reset(version_token)
    has_changes = result.fetched_count > 0
    print(f"API_PREFLIGHT_HAS_CHANGES={has_changes}")
    return has_changes


def run_gx_api_quality_gate(**context):
    """Validate the selected API dataset's immutable Silver candidate."""
    from airflow.exceptions import AirflowException, AirflowFailException
    from gx_airflow_adapter import GXAirflowError, NON_RETRYABLE
    from gx_api_gate import validate_api_candidate_dataset

    dag_run = context.get("dag_run")
    dataset_id = dag_run.conf.get("dataset_id") if dag_run else None
    dataset_id = dataset_id or context.get("params", {}).get("dataset_id")
    if not dataset_id:
        raise ValueError("dataset_id is required for the GX API gate")
    config = get_dataset_config(dataset_id, dag_run.conf.get("model_version") if dag_run else None)
    try:
        return validate_api_candidate_dataset(
            dataset_id=str(dataset_id),
            contract_version=config.gx_contract_version,
            run_id=str(context.get("run_id") or ""),
        )
    except GXAirflowError as exc:
        if exc.code in NON_RETRYABLE or not exc.retryable:
            raise AirflowFailException(str(exc)) from exc
        raise AirflowException(str(exc)) from exc


def publish_gx_approved_silver_candidate(**context):
    """CAS-publish only the exact Silver candidate approved by GX."""
    from airflow.exceptions import AirflowFailException
    from gx_candidate_publisher import CandidatePublishError, publish_api_candidate

    dag_run = context.get("dag_run")
    dataset_id = dag_run.conf.get("dataset_id") if dag_run else None
    dataset_id = dataset_id or context.get("params", {}).get("dataset_id")
    if not dataset_id:
        raise AirflowFailException("dataset_id is required for candidate publication")
    gx_result = context["ti"].xcom_pull(task_ids="gx_validate_silver")
    if not isinstance(gx_result, dict):
        raise AirflowFailException("GX Silver approval XCom is missing")
    try:
        return publish_api_candidate(
            dataset_id=str(dataset_id),
            run_id=str(context.get("run_id") or ""),
            gx_result=gx_result,
        )
    except CandidatePublishError as exc:
        raise AirflowFailException(str(exc)) from exc


def run_gx_gold_quality_gate(**context):
    """Validate the sealed dbt Gold candidate before publication."""
    from airflow.exceptions import AirflowException, AirflowFailException
    from gx_airflow_adapter import GXAirflowError, NON_RETRYABLE
    from gx_dbt_candidate_gate import validate_dbt_gold_candidate

    dag_run = context.get("dag_run")
    dataset_id = dag_run.conf.get("dataset_id") if dag_run else None
    dataset_id = dataset_id or context.get("params", {}).get("dataset_id")
    if not dataset_id:
        raise ValueError("dataset_id is required for the GX Gold gate")
    try:
        token = MODEL_VERSION.set(dag_run.conf.get("model_version") if dag_run else None)
        try:
            return validate_dbt_gold_candidate(
                dataset_id=str(dataset_id),
                run_id=str(context.get("run_id") or ""),
            )
        finally:
            MODEL_VERSION.reset(token)
    except GXAirflowError as exc:
        if exc.code in NON_RETRYABLE or not exc.retryable:
            raise AirflowFailException(str(exc)) from exc
        raise AirflowException(str(exc)) from exc


def run_gx_reconciliation_gate(**context):
    """Reconcile Silver with the sealed dbt Gold candidate."""
    from airflow.exceptions import AirflowException, AirflowFailException
    from gx_airflow_adapter import GXAirflowError, NON_RETRYABLE
    from gx_dbt_candidate_gate import reconcile_dbt_gold_candidate

    dag_run = context.get("dag_run")
    dataset_id = dag_run.conf.get("dataset_id") if dag_run else None
    dataset_id = dataset_id or context.get("params", {}).get("dataset_id")
    if not dataset_id:
        raise ValueError("dataset_id is required for GX reconciliation")
    try:
        token = MODEL_VERSION.set(dag_run.conf.get("model_version") if dag_run else None)
        try:
            return reconcile_dbt_gold_candidate(
                dataset_id=str(dataset_id),
                run_id=str(context.get("run_id") or ""),
            )
        finally:
            MODEL_VERSION.reset(token)
    except GXAirflowError as exc:
        if exc.code in NON_RETRYABLE or not exc.retryable:
            raise AirflowFailException(str(exc)) from exc
        raise AirflowException(str(exc)) from exc


def publish_gx_approved_gold_candidate(**context):
    """Publish only the dbt candidate approved by both GX candidate gates."""
    from airflow.exceptions import AirflowFailException
    from api_dataset_registry import get_dataset_config
    from dbt_gold_runtime import publish

    dag_run = context.get("dag_run")
    dataset_id = dag_run.conf.get("dataset_id") if dag_run else None
    dataset_id = dataset_id or context.get("params", {}).get("dataset_id")
    if not dataset_id:
        raise AirflowFailException("dataset_id is required for Gold publication")
    ti = context["ti"]
    gold_result = ti.xcom_pull(task_ids="gx_validate_gold")
    reconciliation_result = ti.xcom_pull(task_ids="gx_reconcile_silver_gold")
    try:
        publish(
            get_dataset_config(str(dataset_id), dag_run.conf.get("model_version") if dag_run else None),
            str(context.get("run_id") or ""),
            gx_gold_result=gold_result,
            gx_reconciliation_result=reconciliation_result,
        )
    except RuntimeError as exc:
        raise AirflowFailException(str(exc)) from exc
    return {
        "status": "PUBLISHED",
        "dataset_id": str(dataset_id),
        "gold_validation_id": gold_result["validation_id"],
        "reconciliation_validation_id": reconciliation_result["validation_id"],
    }


def select_api_flow(dag_run=None, params=None):
    conf = dag_run.conf if dag_run and dag_run.conf else {}
    return "api_preflight" if (conf.get("dataset_id") or (params or {}).get("dataset_id")) else "ingest_unregistered"


def model_stage_enabled(stage_field, dag_run=None, params=None):
    conf = dag_run.conf if dag_run and dag_run.conf else {}
    dataset_id = conf.get("dataset_id") or (params or {}).get("dataset_id")
    config = get_dataset_config(dataset_id, conf.get("model_version"))
    enabled = bool(getattr(config, stage_field))
    if enabled:
        from gx_route_resolver import resolve_route

        layers = ("bronze", "silver") if stage_field == "silver_processor" else ("gold", "reconciliation")
        for layer in layers:
            resolve_route(
                dataset_id=dataset_id, data_layer=layer, source_kind="api",
                execution_engine="sql", contract_version=config.gx_contract_version,
            )
    return enabled


with DAG(
    "api_dataset_pipeline",
    default_args=default_args,
    description=(
        "Generic registered API dataset orchestration: "
        "API -> Bronze -> Silver -> Gold -> Trino"
    ),
    schedule_interval=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    template_searchpath=os.getenv("SPARK_TEMPLATE_SEARCHPATH", "/opt/airflow/k8s/spark/templates").split(os.pathsep),
    tags=[
        "lakehouse",
        "api",
        "multi-dataset",
    ],
    params={
        "dataset_id": Param(
            None,
            type=["null", "string"],
            title="Dataset",
            description=(
                "Optional model ID for manual API runs. "
                "Portal runs use the model attached to the source."
            ),
        ),
    },
) as dag:
    choose_api_flow = BranchPythonOperator(
        task_id="choose_api_flow",
        python_callable=select_api_flow,
    )
    ingest_unregistered = SparkKubernetesOperator(
        task_id="ingest_unregistered",
        application_file="spark-api-dataset-airflow.yaml",
        params={"command": "ingest-unregistered"},
        namespace="lakehouse-spark",
        kubernetes_conn_id="kubernetes_default",
        get_logs=True,
        log_events_on_failure=True,
        startup_timeout_seconds=600,
        delete_on_termination=True,
        pool="spark_k8s",
        retries=1,
    )
    choose_api_flow >> ingest_unregistered

    api_preflight = ShortCircuitOperator(
        task_id="api_preflight",
        python_callable=api_preflight_should_continue,
    )

    ingest_bronze = SparkKubernetesOperator(
        task_id="ingest_bronze",
        application_file="spark-api-dataset-airflow.yaml",
        params={"command": "ingest-bronze"},
        namespace="lakehouse-spark",
        kubernetes_conn_id="kubernetes_default",
        get_logs=True,
        log_events_on_failure=True,
        startup_timeout_seconds=600,
        delete_on_termination=True,
        pool="spark_k8s",
    )

    validate_bronze = BashOperator(
        task_id="validate_bronze",
        bash_command=runner_command(
            "validate-bronze"
        ),
        env=COMMON_ENV,
        append_env=True,
    )

    process_silver = BashOperator(
        task_id="process_silver",
        bash_command=runner_command(
            "prepare-silver-candidate"
        ),
        env=COMMON_ENV,
        append_env=True,
    )

    gx_validate_silver = PythonOperator(
        task_id="gx_validate_silver",
        python_callable=run_gx_api_quality_gate,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    publish_silver_candidate = PythonOperator(
        task_id="publish_silver_candidate",
        python_callable=publish_gx_approved_silver_candidate,
        retries=0,
    )

    validate_silver = BashOperator(
        task_id="validate_silver",
        bash_command=runner_command("validate-silver"),
        env=COMMON_ENV,
        append_env=True,
    )

    process_silver_enabled = ShortCircuitOperator(
        task_id="process_silver_enabled",
        python_callable=model_stage_enabled,
        op_kwargs={"stage_field": "silver_processor"},
    )
    process_gold_enabled = ShortCircuitOperator(
        task_id="process_gold_enabled",
        python_callable=model_stage_enabled,
        op_kwargs={"stage_field": "dbt_selector"},
    )
    prepare_gold = BashOperator(
        task_id="prepare_gold",
        bash_command=runner_command("prepare-gold"),
        env=COMMON_ENV,
        append_env=True,
    )

    process_gold = BashOperator(
        task_id="process_gold",
        bash_command=runner_command("process-gold"),
        env=COMMON_ENV,
        append_env=True,
    )

    validate_gold = BashOperator(
        task_id="validate_gold",
        bash_command=runner_command("validate-gold"),
        env=COMMON_ENV,
        append_env=True,
    )

    gx_validate_gold = PythonOperator(
        task_id="gx_validate_gold",
        python_callable=run_gx_gold_quality_gate,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    gx_reconcile_silver_gold = PythonOperator(
        task_id="gx_reconcile_silver_gold",
        python_callable=run_gx_reconciliation_gate,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    publish_gold = PythonOperator(
        task_id="publish_gold",
        python_callable=publish_gx_approved_gold_candidate,
        retries=0,
    )

    trino_smoke_test = BashOperator(
        task_id="trino_smoke_test",
        bash_command=runner_command(
            "trino-smoke-test"
        ),
        env=COMMON_ENV,
        append_env=True,
    )

    (
        choose_api_flow
        >> api_preflight
        >> ingest_bronze
        >> process_silver_enabled
        >> validate_bronze
        >> process_silver
        >> gx_validate_silver
        >> publish_silver_candidate
        >> validate_silver
        >> process_gold_enabled
        >> prepare_gold
        >> process_gold
        >> validate_gold
        >> gx_validate_gold
        >> gx_reconcile_silver_gold
        >> publish_gold
        >> trino_smoke_test
    )
