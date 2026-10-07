"""Deterministically separate one raw extraction record into known and extra fields."""

from __future__ import annotations

import re
import unicodedata
from typing import Any

from .envelope import ExtractionEnvelope, FieldMapping, MappingConflict


def normalize_field_name(value: str) -> str:
    text = unicodedata.normalize("NFKD", str(value).strip().lower())
    text = "".join(character for character in text if not unicodedata.combining(character))
    return re.sub(r"[^a-z0-9]+", "_", text.replace("đ", "d")).strip("_")


def _equivalent(left: Any, right: Any) -> bool:
    return (left is None and right is None) or str(left).strip() == str(right).strip()


def separate_fields(raw_record: dict[str, Any], canonical_fields: set[str], aliases: dict[str, str], *, extraction_confidence: float | None = None) -> ExtractionEnvelope:
    if not isinstance(raw_record, dict):
        raise TypeError("raw_record must be a dictionary")
    canonical, extra, mappings, candidates = {}, {}, [], {}
    normalized_aliases = {normalize_field_name(key): value for key, value in aliases.items()}
    normalized_canonical = {normalize_field_name(key): key for key in canonical_fields}
    for source_field, value in raw_record.items():
        normalized = normalize_field_name(source_field)
        target = normalized_canonical.get(normalized) or normalized_aliases.get(normalized)
        if not target:
            extra[source_field] = value
            continue
        candidates.setdefault(target, []).append((source_field, value))
        mappings.append(FieldMapping(
            source_field=source_field, normalized_source_field=normalized,
            canonical_field=target,
            mapping_type="EXACT" if normalized in normalized_canonical else "ALIAS",
            confidence=1.0 if normalized in normalized_canonical else 0.95,
        ))
    conflicts = []
    for canonical_field, values in candidates.items():
        first_value = values[0][1]
        if all(_equivalent(first_value, value) for _, value in values[1:]):
            canonical[canonical_field] = first_value
        else:
            conflicts.append(MappingConflict(
                canonical_field=canonical_field,
                source_fields=[source for source, _ in values],
                source_values=[value for _, value in values],
            ))
    envelope = ExtractionEnvelope(
        raw_record=dict(raw_record), canonical_fields=canonical, extra_fields=extra,
        field_mappings=mappings, mapping_conflicts=conflicts,
        extraction_confidence=extraction_confidence,
    )
    validate_envelope(envelope)
    return envelope


def validate_envelope(envelope: ExtractionEnvelope) -> None:
    raw_keys = set(envelope.raw_record)
    mapped_source_keys = {mapping.source_field for mapping in envelope.field_mappings}
    extra_keys = set(envelope.extra_fields)
    if mapped_source_keys | extra_keys != raw_keys:
        missing = raw_keys - (mapped_source_keys | extra_keys)
        unexpected = (mapped_source_keys | extra_keys) - raw_keys
        raise ValueError(f"Envelope key coverage failed; missing={missing}, unexpected={unexpected}")
    if not mapped_source_keys.isdisjoint(extra_keys):
        raise ValueError("A source field cannot be both mapped and extra")
