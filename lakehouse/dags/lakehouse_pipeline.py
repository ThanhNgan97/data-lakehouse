from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


def finalize_auto_dashboard(**context):
    """Persist the spec after Gold succeeds, independent of browser polling."""
    import os
    import sys

    sys.path.insert(0, "/opt/airflow/backend")
    from db.database import SessionLocal
    from db.models import DashboardRegistry, DashboardSpec, SourceFile, UploadHistory
    from services.auto_dashboard import build_dashboard_spec, registry_scope
    from services.gold_reader import load_gold_records

    dag_run = context["dag_run"]
    conf = dag_run.conf or {}
    upload_id = conf.get("upload_id")
    source_file_id = conf.get("source_file_id")
    db = SessionLocal()
    try:
        event = db.query(UploadHistory).filter(UploadHistory.id == upload_id).first()
        source = db.query(SourceFile).filter(SourceFile.id == source_file_id).first()
        if not event or not source:
            raise RuntimeError("Upload/source file record was not found during dashboard finalization")
        source.processing_status = "success"
        event.pipeline_status = "success"
        records = load_gold_records(
            source_file_id,
            base_url=os.getenv("TRINO_INTERNAL_URL", "http://trino:8080"),
        )
        if not records:
            records = (event.metadata_info or {}).get("parsed_data") or []
        if not records:
            event.dashboard_status = "requires_review"
            db.commit()
            return
        spec = build_dashboard_spec(records, source_file_id=source_file_id)
        if spec["dataset_type"] == "UNKNOWN":
            event.dashboard_status = "requires_review"
            db.commit()
            return
        existing = db.query(DashboardSpec).filter(
            DashboardSpec.source_file_id == source_file_id,
            DashboardSpec.schema_fingerprint == spec["schema_fingerprint"],
        ).first()
        if not existing:
            db.add(DashboardSpec(
                dataset_type=spec["dataset_type"], source_file_id=source_file_id,
                spec_version=spec["spec_version"], schema_fingerprint=spec["schema_fingerprint"],
                spec_json=spec, quality_score=spec["quality_score"],
            ))
        registry = db.query(DashboardRegistry).filter(
            DashboardRegistry.dataset_type == registry_scope(spec["dataset_type"], spec["schema_fingerprint"], source_file_id)
        ).first()
        if not registry:
            registry = DashboardRegistry(
                dataset_type=registry_scope(spec["dataset_type"], spec["schema_fingerprint"], source_file_id),
                dashboard_key=spec["dashboard_key"],
            )
            db.add(registry)
        if registry.schema_fingerprint != spec["schema_fingerprint"]:
            registry.schema_fingerprint = spec["schema_fingerprint"]
            registry.spec_version = spec["spec_version"]
            registry.sync_status = "pending"
        source.dataset_type = spec["dataset_type"]
        source.classification_confidence = spec["classification"]["confidence"]
        event.dashboard_key = registry.dashboard_key
        event.dashboard_status = "spec_ready"
        if os.getenv("SUPERSET_AUTO_SYNC", "false").lower() in {"1", "true", "yes"}:
            from services.superset_generator import SupersetClient, sync_dashboard_spec
            try:
                sync_dashboard_spec(
                    SupersetClient(
                        os.getenv("SUPERSET_INTERNAL_URL", "http://superset:8088"),
                        os.getenv("SUPERSET_USERNAME", "admin"),
                        os.getenv("SUPERSET_PASSWORD", "admin"),
                    ),
                    spec, registry, int(os.getenv("SUPERSET_DATABASE_ID", "1")),
                )
                event.dashboard_status = "ready"
            except Exception as exc:
                registry.sync_status = "failed"
                registry.last_error = str(exc)
                event.dashboard_status = "failed"
        db.commit()
    finally:
        db.close()

default_args = {
    'owner': 'lakehouse',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    'lakehouse_pipeline',
    default_args=default_args,
    description='Pipeline for Lakehouse: Bronze -> Silver -> Gold (Tối ưu hóa 4 bước)',
    schedule_interval=None, # Triggered externally via API
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['lakehouse'],
) as dag:

    # Task 1: Ingest unstructured file to Parquet (Bronze) - Tối ưu đa luồng & Hybrid AI
    ingest_bronze = BashOperator(
        task_id='ingest_bronze',
        bash_command=(
            'cd /opt/airflow/spark && python spark_ingest_bronze.py '
            '--run_id "{{ run_id }}" '
            '--object_key "{{ dag_run.conf.get(\'object_key\', \'\') }}" '
            '--source_file_id "{{ dag_run.conf.get(\'source_file_id\', 0) }}" '
            '--upload_id "{{ dag_run.conf.get(\'upload_id\', 0) }}" '
            '--source_checksum "{{ dag_run.conf.get(\'checksum_sha256\', \'\') }}"'
        ),
    )

    # Task 2: Merge Parquet to Iceberg (Silver) with Nessie
    bronze_to_silver = BashOperator(
        task_id='bronze_to_silver',
        bash_command=(
            'cd /opt/airflow/spark && python spark_bronze_to_silver.py '
            '--run_id "{{ run_id }}" '
            '--source_file_id "{{ dag_run.conf.get(\'source_file_id\', 0) }}"'
        ),
    )

    # Task 3: Aggregate Silver to Gold Data Marts
    silver_to_gold = BashOperator(
        task_id='silver_to_gold',
        bash_command='cd /opt/airflow/spark && python spark_silver_to_gold.py',
    )

    # Task 4: Predictive Analysis in Gold Layer
    predictive_analysis = BashOperator(
        task_id='predictive_analysis',
        bash_command='cd /opt/airflow/spark && python spark_predictive_analysis.py',
    )

    generate_dashboard_spec = PythonOperator(
        task_id='generate_dashboard_spec',
        python_callable=finalize_auto_dashboard,
    )

    # Define the 4-step pipeline flow for Frontend & Airflow tracking
    ingest_bronze >> bronze_to_silver >> silver_to_gold >> predictive_analysis >> generate_dashboard_spec
