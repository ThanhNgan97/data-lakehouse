import os
from pathlib import Path

# Load backend/.env first, then project-root .env as fallback
try:
    from dotenv import load_dotenv
    _backend_env_path = Path(__file__).resolve().parent.parent / ".env"
    _root_env_path = Path(__file__).resolve().parent.parent.parent / ".env"

    if _backend_env_path.exists():
        load_dotenv(_backend_env_path, override=False)

    if _root_env_path.exists():
        load_dotenv(_root_env_path, override=False)
except ImportError:
    pass  # python-dotenv chưa cài — biến hệ thống vẫn được đọc qua os.getenv

SECRET_KEY = os.getenv("SECRET_KEY", "nhuquynh_data_lakehouse_secret_key")
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_HOURS = 12

# MinIO Config
MINIO_URL         = os.getenv("MINIO_URL",         "127.0.0.1:9000")
MINIO_ACCESS_KEY  = os.getenv("MINIO_ACCESS_KEY",  "minioadmin")
MINIO_SECRET_KEY  = os.getenv("MINIO_SECRET_KEY",  "minioadmin")
MINIO_BUCKET_NAME = os.getenv("MINIO_BUCKET_NAME", "university-lakehouse")

# Nessie
NESSIE_API_URL = os.getenv("NESSIE_API_URL", "http://localhost:19120/api/v1")

# Airflow
AIRFLOW_WEBSERVER_URL = os.getenv("AIRFLOW_WEBSERVER_URL", "http://localhost:8080")

# Superset public URL used by the frontend. Dashboard identity is a stable slug
# from dashboard_registry, never an upload id.
SUPERSET_PUBLIC_URL = os.getenv("SUPERSET_PUBLIC_URL", "http://localhost:8088")
SUPERSET_INTERNAL_URL = os.getenv("SUPERSET_INTERNAL_URL", SUPERSET_PUBLIC_URL)
SUPERSET_USERNAME = os.getenv("SUPERSET_USERNAME", "admin")
SUPERSET_PASSWORD = os.getenv("SUPERSET_PASSWORD", "admin")
SUPERSET_DATABASE_ID = int(os.getenv("SUPERSET_DATABASE_ID", "1"))
SUPERSET_AUTO_SYNC = os.getenv("SUPERSET_AUTO_SYNC", "false").lower() in {"1", "true", "yes"}

