# Sprint 1 rollback

Sprint 1 is additive. It does not alter the Silver or Gold table schema and it
does not migrate Superset resources.

## Rollback procedure

1. Restore the previous `spark_ingest_bronze.py` behavior and its structured
   Gemini response schema.
2. Restore the previous explicit Bronze read schema in
   `spark_bronze_to_silver.py`.
3. Leave existing Bronze Parquet objects in place. Older readers ignore the
   additive envelope columns.
4. Re-run only files that failed ingestion; do not delete successful Bronze,
   Silver or Gold data.
5. Verify source 1 remains 34 Gold rows and source 4 remains 15 Gold rows.
6. Verify dashboard IDs 6 and 7 remain `ready`.

No table drop, recursive object deletion or Superset resource deletion is part
of this rollback.
