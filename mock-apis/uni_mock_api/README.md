# University Mock API

The service reads from an existing PostgreSQL database using read-only transactions. Give it a database login with SELECT access to the mock tables. The image contains the API and dependencies. Database setup and cleanup happen separately.

Set `UNI_MOCK_DATABASE_URL` in the shell or the root Compose `.env`. For PostgreSQL on the same Compose network, use a URL such as `postgresql://mock_reader:PASSWORD@postgres:5432/uni_mock_db`. For PostgreSQL running on the Windows host with Docker Desktop, use `host.docker.internal` as the hostname.

Use `GET /api/v1/tables` to list the 42 supported tables from the `uni_mock_db` DDL. Use `GET /api/v1/tables/{table_name}` to read each table separately. Responses preserve column names from PostgreSQL. Tables outside the supported list return HTTP 404.

The DDL declares no primary keys, so cursors use PostgreSQL row locations (`ctid`). Keep mock data static during ingestion and begin at the first page after reloading or rewriting a table.

Run from the repository root.

```powershell
docker compose -p newdirection -f docker-compose.yml -f docker-compose.mock-api.yml up -d --build uni-mock-api
Invoke-RestMethod 'http://localhost:8091/api/v1/tables/STDSV?limit=2'
```

Register one lakehouse API source per table using a URL such as `http://uni-mock-api:8000/api/v1/tables/STDSV` when the worker shares the Compose network. Set `pagination_mode` to `cursor` and `records_path` to `data`. Send the returned `pagination.next_cursor` verbatim as the next request's `cursor`. The final page returns `has_more: false` and `next_cursor: null`. OpenAPI docs are available at `http://localhost:8091/docs`.

## Publish STDSV to Gold

1. Set `UNI_MOCK_STDSV_SNAPSHOT_AT` in the server's Compose environment to an ISO 8601 timestamp with a timezone, such as `2026-12-07T22:00:00+07:00`, and rebuild and recreate `uni-mock-api`. The STDSV endpoint now emits a snapshot record ID and timestamp. Keep the source table static through the full sync. After refreshing the fixture, set a later timestamp and recreate the container. A sync for an already ingested timestamp returns no new records.
2. Deploy the [API model and Spark runtime](../../k8s/spark/README.md#deploy-api-models). The active API model directory and `lakehouse-api-models` ConfigMap must include `education.stdsv.yaml` and `stdsv.schema.json`. Deploy the updated Spark image, GX registries and dbt project. Confirm the GX validator and dbt worker are running.
3. Edit the existing `STDSV` source with the same URL and account. Select model `education.stdsv@1.0.0`, keep cursor pagination and records path `data`, then sync. The new run writes governed Bronze under `bronze/api/education/stdsv/`, replaces the Silver snapshot and publishes `lakehouse.gold.stdsv` through the GX Gold and reconciliation gates.
4. After Gold publish succeeds, compare `SELECT count(*) FROM lakehouse.gold.stdsv` in Trino with `SELECT count(*) FROM public."STDSV"` in PostgreSQL. Each Gold row represents one source snapshot row.

## Publish the other tables to Gold

Set `UNI_MOCK_SNAPSHOT_AT` to the fixture timestamp with a timezone, then rebuild
and recreate the mock API. STDSV keeps its existing timestamp override when set.
Keep the database static while that snapshot is being ingested and advance the
timestamp after loading new fixture data. The first Gold run needs a non-empty
table. A sync with no rows produces no new snapshot.

Deploy the updated API model directory and Spark ConfigMap, use a new Spark
image containing the shared snapshot processor, and deploy the updated GX
registries and dbt project. Restart the GX validator after updating its config.

Save one source per table with cursor pagination and records path `data`. For
example, use `/api/v1/tables/CTDMH` with model `education.ctdmh@1.0.0`. Sync one
table first, wait for `api_gold.publish`, then compare the count in
`lakehouse.gold.ctdmh` with PostgreSQL before syncing more tables. The same
mapping applies to the other names returned by `GET /api/v1/tables`: the model
is `education.<lowercase table>` and the Gold table is
`lakehouse.gold.<lowercase table>`.
