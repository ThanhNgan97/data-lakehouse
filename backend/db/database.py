import os
import logging
from pathlib import Path
from urllib.parse import quote_plus
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker, declarative_base

# Setup Base for ORM models
Base = declarative_base()

# Read DB connection from environment; fallback to provided credentials
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASSWORD = os.getenv("PG_PASSWORD", "240203")
PG_HOST = os.getenv("PG_HOST", "127.0.0.1")
PG_PORT = os.getenv("PG_PORT", "5432")
PG_DATABASE = os.getenv("PG_DATABASE", "university_db")

# Build SQLAlchemy-compatible URL
_pw = quote_plus(PG_PASSWORD)
DATABASE_URL = f"postgresql://{PG_USER}:{_pw}@{PG_HOST}:{PG_PORT}/{PG_DATABASE}"

# Create engine and session factory
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

# NOTE: In-memory fallback removed. Authentication now requires a real DB.

def get_db():
    """Yield a SQLAlchemy session for dependency injection."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

def init_db():
    """Tự động tạo các bảng và seed tài khoản mặc định vào database."""
    try:
        # Authentication dependencies are only needed while seeding users.
        # Keeping this import local lets Airflow reuse the DB models without
        # installing the API's JWT stack.
        from core.security import get_password_hash
        from db.models import User, UploadHistory, DatasetRegistry, DashboardRegistry
        Base.metadata.create_all(bind=engine)

        # create_all does not add columns to an existing table. These additive,
        # idempotent statements keep older local databases compatible.
        with engine.begin() as conn:
            conn.execute(text("ALTER TABLE upload_history ADD COLUMN IF NOT EXISTS source_file_id INTEGER REFERENCES source_files(id)"))
            conn.execute(text("ALTER TABLE upload_history ADD COLUMN IF NOT EXISTS dashboard_status VARCHAR(50) DEFAULT 'pending'"))
            conn.execute(text("ALTER TABLE upload_history ADD COLUMN IF NOT EXISTS dashboard_key VARCHAR(255)"))
            conn.execute(text("ALTER TABLE upload_history ADD COLUMN IF NOT EXISTS import_job_id INTEGER REFERENCES import_jobs(id)"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS ix_upload_history_import_job_id ON upload_history (import_job_id)"))
            conn.execute(text("ALTER TABLE dashboard_registry ADD COLUMN IF NOT EXISTS resources JSONB DEFAULT '{}'::jsonb"))
    

        db = SessionLocal()
        try:
            existing_user = db.query(User).first()
            if not existing_user:
                logging.info("Initializing database with default users...")
                admin_user = User(
                    username="admin",
                    email="admin@lakehouse.vn",
                    full_name="System Administrator",
                    hashed_password=get_password_hash("admin123"),
                    role="admin",
                    is_active=True
                )
                normal_user = User(
                    username="canbo_truongA",
                    email="canbo_truonga@lakehouse.vn",
                    full_name="Cán bộ Trường A",
                    hashed_password=get_password_hash("user123"),
                    role="user",
                    is_active=True
                )
                db.add(admin_user)
                db.add(normal_user)
                db.commit()
                logging.info("Default users (admin, canbo_truongA) created successfully.")

            kpi_registry = db.query(DatasetRegistry).filter(DatasetRegistry.dataset_type == "KPI").first()
            if not kpi_registry:
                db.add(DatasetRegistry(
                    dataset_type="KPI",
                    required_fields=["ma_chi_tieu", "muc_dat_numeric"],
                    optional_fields=["nhom_don_vi", "quy_danh_gia", "muc_dang_ky_numeric", "ket_qua_he_thong"],
                    canonical_schema={
                        "ma_chi_tieu": "identifier", "nhom_don_vi": "dimension",
                        "quy_danh_gia": "time", "muc_dang_ky_numeric": "target",
                        "muc_dat_numeric": "actual", "ket_qua_he_thong": "status",
                    },
                    gold_table="gold.kpi_chi_tiet_dashboard",
                ))
            dashboard = db.query(DashboardRegistry).filter(DashboardRegistry.dataset_type == "KPI").first()
            if not dashboard:
                db.add(DashboardRegistry(dataset_type="KPI", dashboard_key="auto-kpi-dashboard"))
            db.commit()
        finally:
            db.close()
    except Exception as e:
        logging.warning(f"Database initialization warning (PostgreSQL offline or connecting issue): {e}")

def get_user(username: str, db):
    """Lấy thông tin user từ database.

    `db` must be a SQLAlchemy `Session` provided by `get_db()`.
    Returns a `User` ORM instance or `None`.
    """
    try:
        from db.models import User
        return db.query(User).filter(User.username == username).first()
    except Exception as e:
        logging.error(f"Database error when querying user '{username}': {e}")
        return None
