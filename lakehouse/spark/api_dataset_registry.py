# -*- coding: utf-8 -*-
"""Dataset configs for generic API -> Bronze/Silver/Gold orchestration.

Business schemas and dataset routing live in configs. Reusable ingestion,
Silver mechanics, Gold implementations, and Airflow orchestration must not
branch on dataset-specific business fields.
"""

from __future__ import annotations

import os
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path

from api_models import get_model, load_models, model_checksum
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


@dataclass(frozen=True)
class ApiDatasetConfig:
    dataset: str
    schema_version: str
    json_schema_path: Path
    source_fields: tuple[str, ...]
    spark_source_schema: StructType
    bronze_prefix: str
    record_id_field: str
    source_updated_at_field: str
    source_delete_field: str | None
    sample_validation_fields: tuple[str, ...]
    source_to_canonical: dict[str, str]
    business_key: tuple[str, ...]
    silver_table: str
    quarantine_table: str

    watermark_strategy: str = "timestamp"

    # Day 7.5 orchestration metadata. Defaults preserve compatibility with
    # focused registry fixtures that are not orchestration-enabled.
    source_api_path: str | None = None
    silver_processor: str | None = None
    silver_initializer: str | None = None
    silver_kubernetes: bool = False
    dbt_selector: str | None = None
    gold_table: str | None = None
    model_version: str | None = None
    gx_contract_version: str | None = None

    def __post_init__(self) -> None:
        """Fail fast when declarative dataset configuration is inconsistent."""
        if not self.dataset:
            raise ValueError("dataset must not be empty")

        if not self.schema_version:
            raise ValueError("schema_version must not be empty")

        if not self.watermark_strategy:
            raise ValueError("watermark_strategy must not be empty")

        if not self.source_fields:
            raise ValueError("source_fields must not be empty")

        if len(set(self.source_fields)) != len(self.source_fields):
            raise ValueError("source_fields contains duplicates")

        spark_field_names = tuple(
            field.name
            for field in self.spark_source_schema.fields
        )
        if spark_field_names != self.source_fields:
            raise ValueError(
                "spark_source_schema field order must exactly match source_fields"
            )

        mapping_keys = set(self.source_to_canonical)
        source_field_set = set(self.source_fields)

        missing_mapping = source_field_set - mapping_keys
        extra_mapping = mapping_keys - source_field_set
        if missing_mapping or extra_mapping:
            raise ValueError(
                "source_to_canonical must map exactly source_fields; "
                f"missing={sorted(missing_mapping)}, "
                f"extra={sorted(extra_mapping)}"
            )

        canonical_fields = self.canonical_fields
        if len(set(canonical_fields)) != len(canonical_fields):
            raise ValueError(
                "source_to_canonical contains duplicate canonical fields"
            )

        required_source_fields = [
            self.record_id_field,
            self.source_updated_at_field,
        ]
        if self.source_delete_field is not None:
            required_source_fields.append(
                self.source_delete_field
            )

        missing_required_source_fields = [
            field_name
            for field_name in required_source_fields
            if field_name not in source_field_set
        ]
        if missing_required_source_fields:
            raise ValueError(
                "configured source control field(s) missing from source_fields: "
                f"{missing_required_source_fields}"
            )

        invalid_sample_fields = [
            field_name
            for field_name in self.sample_validation_fields
            if field_name not in source_field_set
        ]
        if invalid_sample_fields:
            raise ValueError(
                "sample_validation_fields contains unknown source field(s): "
                f"{invalid_sample_fields}"
            )

        canonical_field_set = set(canonical_fields)
        invalid_business_key = [
            field_name
            for field_name in self.business_key
            if field_name not in canonical_field_set
        ]
        if not self.business_key or invalid_business_key:
            raise ValueError(
                "business_key must contain configured canonical field(s); "
                f"invalid={invalid_business_key}"
            )

        if not self.silver_table:
            raise ValueError("silver_table must not be empty")

        if not self.quarantine_table:
            raise ValueError("quarantine_table must not be empty")

        if self.source_api_path and not self.source_api_path.startswith("/"):
            raise ValueError("source_api_path must start with '/'")
        if self.silver_processor and self.silver_processor.count(":") != 1:
            raise ValueError("silver_processor must use 'module:function' format")
        if self.silver_initializer and self.silver_initializer.count(":") != 1:
            raise ValueError("silver_initializer must use 'module:function' format")
        if self.dbt_selector or self.gold_table:
            if not self.silver_processor or not self.dbt_selector or not self.gold_table:
                raise ValueError("Gold requires a Silver processor, dbt selector and Gold table")
            from dbt_gold_contract import require_config
            require_config(self)

    @property
    def canonical_fields(self) -> tuple[str, ...]:
        """Return canonical fields in configured source-field order."""
        return tuple(
            self.source_to_canonical[source_name]
            for source_name in self.source_fields
        )

    def canonical_field(self, source_field: str) -> str:
        """Resolve one configured source field to its canonical name."""
        try:
            return self.source_to_canonical[source_field]
        except KeyError as exc:
            raise ValueError(
                f"Source field '{source_field}' has no canonical mapping"
            ) from exc

    @property
    def delete_supported(self) -> bool:
        """Whether this source contract contains an explicit delete flag."""
        return self.source_delete_field is not None

    @property
    def orchestration_ready(self) -> bool:
        """Whether all Day 7.5 routing metadata is configured."""
        return bool(self.silver_processor and self.dbt_selector and self.gold_table)


# Compatibility identifiers used by existing dataset processors.
LEARNING_OUTCOMES_DATASET = "education.learning_outcomes"
TEACHING_PROGRESS_DATASET = "education.teaching_progress"


def _spark_config(model):
    values = dict(model.definition)
    values.pop("dataset_id")
    values.pop("dbt", None)
    values.pop("dashboard_slug", None)
    values.pop("superset_dimensions", None)
    values.pop("portal_release", None)
    values.setdefault("source_delete_field", None)
    fields = values.pop("fields")
    types = {
        "boolean": BooleanType, "double": DoubleType, "integer": IntegerType,
        "long": LongType, "string": StringType, "timestamp": TimestampType,
    }
    values["source_fields"] = tuple(field["name"] for field in fields)
    values["spark_source_schema"] = StructType([
        StructField(field["name"], types[field["type"]](), field.get("nullable", False))
        for field in fields
    ])
    values["json_schema_path"] = (model.path.parent / values["json_schema_path"]).resolve()
    for key in ("sample_validation_fields", "business_key"):
        values[key] = tuple(values[key])
    return ApiDatasetConfig(dataset=model.dataset_id, **values)


MODEL_VERSION = ContextVar("api_model_version", default=None)


def get_dataset_config(dataset: str, version: str | None = None, *, checksum: str | None = None) -> ApiDatasetConfig:
    model = get_model(dataset, version or MODEL_VERSION.get() or os.getenv("API_MODEL_VERSION") or None)
    expected = checksum or os.getenv("API_MODEL_CHECKSUM")
    if expected and model_checksum(model) != expected:
        raise ValueError("Published API model does not match the pinned bundle")
    return _spark_config(model)


DATASETS = {
    model.dataset_id: _spark_config(model)
    for model in load_models().values()
}
