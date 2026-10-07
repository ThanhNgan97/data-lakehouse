"""Immutable extraction envelope for controlled dynamic-schema ingestion."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import hashlib
import json
from typing import Any

EXTRACTION_VERSION = "kpi-extraction-v2"
MAPPING_VERSION = "kpi-mapping-v1"


def stable_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def stable_hash(value: Any) -> str:
    return hashlib.sha256(stable_json(value).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class FieldMapping:
    source_field: str
    normalized_source_field: str
    canonical_field: str
    mapping_type: str
    confidence: float
    mapping_version: str = MAPPING_VERSION
    transform: str | None = None


@dataclass(frozen=True)
class MappingConflict:
    canonical_field: str
    source_fields: list[str]
    source_values: list[Any]
    reason: str = "MULTIPLE_SOURCE_VALUE_CONFLICT"


@dataclass
class ExtractionEnvelope:
    raw_record: dict[str, Any]
    canonical_fields: dict[str, Any]
    extra_fields: dict[str, Any]
    field_mappings: list[FieldMapping] = field(default_factory=list)
    mapping_conflicts: list[MappingConflict] = field(default_factory=list)
    extraction_version: str = EXTRACTION_VERSION
    mapping_version: str = MAPPING_VERSION
    extraction_confidence: float | None = None

    @property
    def raw_record_hash(self) -> str:
        return stable_hash(self.raw_record)

    def storage_columns(self) -> dict[str, str | None]:
        return {
            "raw_record_json": stable_json(self.raw_record),
            "canonical_fields_json": stable_json(self.canonical_fields),
            "extra_fields_json": stable_json(self.extra_fields),
            "field_mappings_json": stable_json([asdict(item) for item in self.field_mappings]),
            "mapping_conflicts_json": stable_json([asdict(item) for item in self.mapping_conflicts]),
            "extraction_version": self.extraction_version,
            "mapping_version": self.mapping_version,
            "raw_record_hash": self.raw_record_hash,
        }
