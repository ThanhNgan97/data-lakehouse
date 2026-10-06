"""CLI utility to sync the latest stored Dashboard Spec to Superset."""

import argparse
import os

from core.config import (
    SUPERSET_DATABASE_ID, SUPERSET_INTERNAL_URL, SUPERSET_PASSWORD, SUPERSET_USERNAME,
)
from db.database import SessionLocal
from db.models import DashboardRegistry, DashboardSpec, UploadHistory
from services.superset_generator import SupersetClient, sync_dashboard_spec
from services.auto_dashboard import build_dashboard_spec, registry_scope
from services.gold_reader import load_gold_records


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-file-id", type=int, required=True)
    parser.add_argument("--rebuild-from-gold", action="store_true")
    args = parser.parse_args()
    db = SessionLocal()
    try:
        stored = (
            db.query(DashboardSpec).filter(DashboardSpec.source_file_id == args.source_file_id)
            .order_by(DashboardSpec.created_at.desc()).first()
        )
        if not stored:
            raise RuntimeError("Dashboard Spec not found")
        if args.rebuild_from_gold:
            records = load_gold_records(
                args.source_file_id,
                base_url=os.getenv("TRINO_INTERNAL_URL", "http://trino:8080"),
            )
            spec = build_dashboard_spec(records, source_file_id=args.source_file_id)
            stored.spec_json = spec
            stored.schema_fingerprint = spec["schema_fingerprint"]
            stored.quality_score = spec["quality_score"]
        else:
            spec = stored.spec_json
        scope = registry_scope(stored.dataset_type, spec["schema_fingerprint"], args.source_file_id)
        registry = db.query(DashboardRegistry).filter(DashboardRegistry.dataset_type == scope).first()
        if not registry:
            registry = DashboardRegistry(
                dataset_type=scope,
                dashboard_key=spec["dashboard_key"],
                schema_fingerprint=spec["schema_fingerprint"],
            )
            db.add(registry)
            db.flush()
        result = sync_dashboard_spec(
            SupersetClient(SUPERSET_INTERNAL_URL, SUPERSET_USERNAME, SUPERSET_PASSWORD),
            spec, registry, SUPERSET_DATABASE_ID,
        )
        for event in db.query(UploadHistory).filter(UploadHistory.source_file_id == args.source_file_id):
            event.dashboard_status = "ready"
            event.dashboard_key = registry.dashboard_key
        db.commit()
        print({"status": "ready", "dashboard_key": registry.dashboard_key, **result})
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


if __name__ == "__main__":
    main()
