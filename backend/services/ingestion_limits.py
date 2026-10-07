"""Limits shared by every file-ingestion adapter."""

import os


MAX_FILE_BYTES = int(os.getenv("INGESTION_MAX_FILE_BYTES", str(100 * 1024 * 1024)))
MAX_FILE_MB = MAX_FILE_BYTES // (1024 * 1024)
