"""Backward-compatible additive migration for local/demo databases.

New installations are handled by ``db.database.init_db``. This script remains
available for operators who want to run the migration explicitly.
"""

import os
import sys

from sqlalchemy import text

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from db.database import engine
from db import models  # noqa: F401 - register all ORM tables
from db.database import Base


def migrate() -> None:
    Base.metadata.create_all(bind=engine)
    with engine.begin() as connection:
        connection.execute(text(
            "ALTER TABLE upload_history ADD COLUMN IF NOT EXISTS "
            "source_file_id INTEGER REFERENCES source_files(id)"
        ))
        connection.execute(text(
            "ALTER TABLE upload_history ADD COLUMN IF NOT EXISTS "
            "dashboard_status VARCHAR(50) DEFAULT 'pending'"
        ))
        connection.execute(text(
            "ALTER TABLE upload_history ADD COLUMN IF NOT EXISTS dashboard_key VARCHAR(255)"
        ))
        connection.execute(text(
            "ALTER TABLE upload_history ADD COLUMN IF NOT EXISTS "
            "import_job_id INTEGER REFERENCES import_jobs(id)"
        ))
        connection.execute(text(
            "CREATE INDEX IF NOT EXISTS ix_upload_history_import_job_id "
            "ON upload_history (import_job_id)"
        ))
        connection.execute(text(
            "ALTER TABLE dashboard_registry ADD COLUMN IF NOT EXISTS resources JSONB DEFAULT '{}'::jsonb"
        ))
    print("Auto Dashboard schema migration completed.")


if __name__ == "__main__":
    migrate()
