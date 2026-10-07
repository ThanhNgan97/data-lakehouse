# Controlled Dynamic Schema — Sprint 1

## Scope

Sprint 1 preserves unknown document fields without promoting them to Silver,
Gold or Superset. The current per-file dashboards remain unchanged.

## Extraction contract

One parser result is the source of truth:

```text
document -> raw_record -> deterministic field separation
                         |- canonical_fields
                         `- extra_fields
```

The envelope stores `field_mappings`, mapping conflicts, extraction/mapping
versions and a stable raw-record hash. Canonical and extra objects are derived
by application code, never extracted independently by Gemini.

## Invariants

```text
mapped_source_keys UNION extra_field_keys = business_raw_keys
mapped_source_keys INTERSECT extra_field_keys = empty
```

Two source fields mapping to one canonical field are accepted only when their
values are equivalent. Different values create
`MULTIPLE_SOURCE_VALUE_CONFLICT`; required-field conflicts skip the record.

## Bronze compatibility

Existing physical KPI columns remain in Bronze for the current Silver job.
The following nullable envelope columns are added to new Parquet objects:

- `raw_record_json`
- `canonical_fields_json`
- `extra_fields_json`
- `field_mappings_json`
- `mapping_conflicts_json`
- `extraction_version`
- `mapping_version`
- `raw_record_hash`

Silver declares these columns when reading mixed old/new Parquet but does not
promote them yet. Registry, approval, semantic views and dashboard reuse are
explicitly deferred to later sprints.

## Baseline (2026-10-07, Asia/Bangkok)

- Source 1 / Q1: 34 Gold rows; dashboard 6; key `auto-kpi-bba1c916fd07-f1`.
- Source 4 / Q3: 15 Gold rows; dashboard 7; key `auto-kpi-25e479bc91e2-f4`.

These values are regression gates for Sprint 1.
