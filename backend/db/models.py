from datetime import datetime
from sqlalchemy import Column, Integer, String, Boolean, DateTime, ForeignKey, Float, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import relationship
from sqlalchemy.sql import func
from db.database import Base

class User(Base):
    __tablename__ = "users"

    id = Column(Integer, primary_key=True, index=True, autoincrement=True)
    username = Column(String(50), unique=True, index=True, nullable=False)
    email = Column(String(100), unique=True, index=True, nullable=True)
    full_name = Column(String(100), nullable=True)
    hashed_password = Column(String(255), nullable=False)
    role = Column(String(20), default="user", nullable=False)  # "admin" or "user"
    is_active = Column(Boolean, default=True, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    def to_dict(self):
        return {
            "id": self.id,
            "username": self.username,
            "email": self.email,
            "full_name": self.full_name,
            "role": self.role,
            "is_active": self.is_active,
            "created_at": self.created_at.isoformat() if self.created_at else None,
        }

class UploadHistory(Base):
    __tablename__ = "upload_history"

    id = Column(Integer, primary_key=True, index=True, autoincrement=True)
    user_id = Column(Integer, ForeignKey("users.id"), index=True, nullable=False)
    filename = Column(String(255), nullable=False)
    file_size_bytes = Column(Float, nullable=False)
    file_type = Column(String(255), nullable=True)
    s3_path = Column(String(500), nullable=False)
    metadata_info = Column(JSONB, nullable=True)  # "metadata" is a reserved word in SQLAlchemy, so we use metadata_info
    status = Column(String(50), default="Uploaded")
    dag_run_id = Column(String(255), nullable=True)
    pipeline_status = Column(String(50), default="pending", nullable=True)
    source_file_id = Column(Integer, ForeignKey("source_files.id"), index=True, nullable=True)
    import_job_id = Column(Integer, ForeignKey("import_jobs.id"), index=True, nullable=True)
    dashboard_status = Column(String(50), default="pending", nullable=True)
    dashboard_key = Column(String(255), nullable=True)
    uploaded_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    uploader = relationship("User", foreign_keys=[user_id])

    def to_dict(self):
        return {
            "id": self.id,
            "user_id": self.user_id,
            "full_name": self.uploader.full_name if self.uploader else None,
            "username": self.uploader.username if self.uploader else None,
            "filename": self.filename,
            "file_size_bytes": self.file_size_bytes,
            "file_type": self.file_type,
            "s3_path": self.s3_path,
            "metadata_info": self.metadata_info,
            "status": self.status,
            "dag_run_id": self.dag_run_id,
            "pipeline_status": self.pipeline_status,
            "source_file_id": self.source_file_id,
            "import_job_id": self.import_job_id,
            "dashboard_status": self.dashboard_status,
            "dashboard_key": self.dashboard_key,
            "uploaded_at": self.uploaded_at.isoformat() if self.uploaded_at else None,
        }


class ImportJob(Base):
    """One user action that can produce one or more independently processed files."""

    __tablename__ = "import_jobs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    input_type = Column(String(20), nullable=False)  # UPLOAD or URL
    source_url = Column(String(2048), nullable=True)
    provider = Column(String(50), nullable=True)
    recursive = Column(Boolean, default=False, nullable=False)
    status = Column(String(50), default="discovered", nullable=False)
    discovered_count = Column(Integer, default=0, nullable=False)
    accepted_count = Column(Integer, default=0, nullable=False)
    success_count = Column(Integer, default=0, nullable=False)
    failed_count = Column(Integer, default=0, nullable=False)
    created_by = Column(Integer, ForeignKey("users.id"), index=True, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    started_at = Column(DateTime(timezone=True), nullable=True)
    completed_at = Column(DateTime(timezone=True), nullable=True)


class SourceFile(Base):
    """A unique file payload. Multiple upload events may reference one payload."""

    __tablename__ = "source_files"

    id = Column(Integer, primary_key=True, autoincrement=True)
    checksum_sha256 = Column(String(64), unique=True, index=True, nullable=False)
    original_filename = Column(String(255), nullable=False)
    file_size_bytes = Column(Float, nullable=False)
    mime_type = Column(String(255), nullable=True)
    storage_path = Column(String(500), nullable=True)
    dataset_type = Column(String(100), index=True, default="UNKNOWN", nullable=False)
    classification_confidence = Column(Float, nullable=True)
    processing_status = Column(String(50), default="pending", nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    processed_at = Column(DateTime(timezone=True), nullable=True)


class DatasetRegistry(Base):
    __tablename__ = "dataset_registry"

    id = Column(Integer, primary_key=True, autoincrement=True)
    dataset_type = Column(String(100), unique=True, index=True, nullable=False)
    canonical_schema = Column(JSONB, nullable=False, default=dict)
    required_fields = Column(JSONB, nullable=False, default=list)
    optional_fields = Column(JSONB, nullable=False, default=list)
    minimum_confidence = Column(Float, default=0.8, nullable=False)
    gold_table = Column(String(255), nullable=True)
    active = Column(Boolean, default=True, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())


class SchemaMapping(Base):
    __tablename__ = "schema_mappings"
    __table_args__ = (UniqueConstraint("dataset_type", "source_field", name="uq_schema_mapping"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    dataset_type = Column(String(100), index=True, nullable=False)
    source_field = Column(String(255), nullable=False)
    canonical_field = Column(String(255), nullable=False)
    semantic_role = Column(String(50), nullable=False)
    confidence = Column(Float, nullable=False)
    mapping_source = Column(String(50), default="rule", nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DashboardRegistry(Base):
    __tablename__ = "dashboard_registry"

    id = Column(Integer, primary_key=True, autoincrement=True)
    dataset_type = Column(String(100), unique=True, index=True, nullable=False)
    dashboard_key = Column(String(255), unique=True, nullable=False)
    superset_dataset_id = Column(Integer, nullable=True)
    superset_dashboard_id = Column(Integer, nullable=True)
    spec_version = Column(String(50), default="1.0", nullable=False)
    schema_fingerprint = Column(String(64), nullable=True)
    sync_status = Column(String(50), default="pending", nullable=False)
    last_error = Column(Text, nullable=True)
    resources = Column(JSONB, nullable=False, default=dict)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())


class DashboardSpec(Base):
    __tablename__ = "dashboard_specs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    dataset_type = Column(String(100), index=True, nullable=False)
    source_file_id = Column(Integer, ForeignKey("source_files.id"), nullable=True)
    spec_version = Column(String(50), nullable=False)
    schema_fingerprint = Column(String(64), index=True, nullable=False)
    spec_json = Column(JSONB, nullable=False)
    quality_score = Column(Float, nullable=False)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
