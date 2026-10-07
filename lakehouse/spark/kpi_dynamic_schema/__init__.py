"""Controlled dynamic-schema primitives for KPI document ingestion."""

from .config import KPI_ALIASES, KPI_CANONICAL_FIELDS, REQUIRED_KPI_FIELDS
from .envelope import ExtractionEnvelope, FieldMapping, MappingConflict, stable_hash, stable_json
from .separator import normalize_field_name, separate_fields, validate_envelope

__all__ = [
    "KPI_ALIASES", "KPI_CANONICAL_FIELDS", "REQUIRED_KPI_FIELDS",
    "ExtractionEnvelope", "FieldMapping", "MappingConflict",
    "stable_hash", "stable_json", "normalize_field_name", "separate_fields", "validate_envelope",
]
