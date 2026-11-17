# Universal registered API integration

## Current design — shared router and convergence (2026-10-28)

```text
ai_semantic_profiler -> branch_router
                        |-> api_flow ---------|
                        |-> kpi_flow ---------|
                        |-> generic_flow -----|-> join_and_smoke_test -> auto_provision_superset
                        |-> relational_flow --|
```

The standalone `validate_input` and `input_router` tasks have been removed.
Validation remains a function called first in `ai_semantic_profiler` and again
by routing/API boundary checks. Explicit registered API inputs produce only a
credential-free Registry routing envelope, without invoking AI, accessing the
source API or scanning staging. File profiling retains its existing behavior.
`branch_router` selects exactly one of the four branches. File-shaped inputs
matching an API schema remain rejected rather than using another run's batch.

The API branch retains its receipt, run identity, checkpoint, Silver/dbt tests,
metadata validation and publication contract. `api_flow.complete` joins the
shared smoke after either publish or NO_CHANGE. There is no separate
`api_flow.trino_smoke_test` task. Shared smoke reuses the existing read-only API
smoke function against Registry outputs, including the mart where applicable.
For NO_CHANGE it checks existing Gold without requiring a new committed batch
or triggering build/publication. It does not go through the orchestration CLI's
committed-batch gate, which is intentionally inappropriate for NO_CHANGE.

Both shared API tasks validate the completion receipt/result identity. The
dashboard task additionally requires the successful shared smoke result; it
returns the existing API dashboard slug (`USE_EXISTING`, `imported=false`).
It never calls the Generic dashboard generator for an API run.

The shared join has four upstream branch endpoints and uses
`NONE_FAILED_MIN_ONE_SUCCESS`. The downstream dashboard uses `ALL_SUCCESS`.
Inactive branches are skipped; a failed active branch blocks convergence.

## Acceptance status — 2026-10-28

The shared-router revision is accepted for the agreed functional scope:

- API/graph unit tests: 29/29 passed (user-provided command output).
- Regression: 38 passed, one known `amount_paid` expected failure; no unexpected
  failure/error/skip or side-effect guard violation; source unchanged during run.
- Backend/UI classifier tests: 23/23 passed; frontend production build passed
  (user-provided command output).
- API sandbox `8b476d1560`: both datasets completed their build/parity checks
  and subsequent NO_CHANGE cases through both shared terminal tasks. Cleanup passed.
- File sandbox `f6b3ceede0`: KPI, Generic, Relational and Silver-only passed;
  cleanup passed. Both sandbox audits recorded application main/checkpoints unchanged.
- D3: user screenshots show the requested graph and live Superset outputs for
  both datasets. The user explicitly confirmed both datasets return NO_CHANGE
  on another sync. This UI acceptance is based on user evidence, not a fresh
  automated inspection of production data or an independently captured live Run ID.

Evidence links and limitations are recorded in [universal-regression.md](universal-regression.md)
and [universal-api-cutover.md](universal-api-cutover.md). This is functional
acceptance on bounded fixtures, not a production scale/performance claim.

Known issues remain: `amount_paid` key inference and differing accented/unaccented
unit names in demo fixtures, which split a chart group. Neither is silently
classified as fixed. Keep the old API DAG paused; concurrent manual execution
is still not protected by a cross-DAG dataset lock.

## Historical implementation notes

The sections below retain earlier checkpoint statements, including pending
statuses and the previous graph. They are historical; the current design and
acceptance sections above supersede them.

## Status and scope

Source implementation only on `feature/universal-api-dbt`, based on the pending
dbt integration Feature. No backend/frontend cutover, API DAG pause, live
ingestion, sandbox publication or migration is performed in this checkpoint.
The two currently supported datasets reuse the same Registry, Silver processors,
dbt SQL models, worker and Gold runtime. No SQL/JVM/resource changes are needed.

The legacy API DAG remains unchanged. Do not run its API ingestion concurrently
with the new Universal API flow: there is no cross-DAG lock. Existing Ozone
checkpoint read/check/write logic assumes serialized ingestion; it is not an
atomic distributed lock. Nessie CAS is a publication conflict guard, not a
substitute for serializing ingestion and Silver processing.

## Input contract

Explicit registered API input uses this shape (illustrative, not a run command):

```json
{
  "input_type": "registered_api",
  "dataset_id": "education.learning_outcomes",
  "source_api_url": "http://ctu-ioc-mock-api:8000/api/v1/education/learning-outcomes",
  "source_api_key": "<supply existing credential through the authorized caller>"
}
```

Use container-reachable endpoints; localhost in Airflow refers to Airflow itself.
Teaching uses dataset `education.teaching_progress` and its own registered API
endpoint. Dataset readiness is validated against `api_dataset_registry.py`.
No source URL default/fallback is allowed for an explicit API request. Missing
token is permitted for an unauthenticated source; inherited mock/profile keys
are removed so a missing credential cannot silently use a different one.

Only http/https URLs without embedded username/password, fragments or whitespace
are accepted. This is a routing contract, not a new URL network-access policy.
Do not expose direct DAG triggering to untrusted callers. Credentials retain the
existing DagRun configuration transport; restrict Airflow access. The new code
does not put credentials/URLs into XCom, argv or run receipts. It does not claim
that Airflow DagRun configuration has become a secret store. Credential-reference
transport and backend URL/auth controls remain future cutover considerations.

API fields cannot be mixed with file/context fields. API fields without the
explicit discriminator fail validation before profiling/staging scans.
Existing file/upload/Airbyte callers without input_type retain the file path;
`input_type=file` is also accepted. File profiling keeps its existing staging
and demo behavior. A file recognized as a registered API schema now fails with
an explicit unsupported-file-import error: it must never substitute the latest
API Bronze batch for the uploaded file. This is an intentional boundary change.

## Graph and data ownership

```text
validate_input -> input_router
  API -> api_flow.api_preflight -> ingest_bronze -> check_ingestion_result
    COMMITTED -> validate_bronze -> process_silver -> validate_silver
      -> dbt_prepare_gold -> dbt_process_gold -> dbt_validate_gold -> dbt_publish_gold
      -> trino_smoke_test -> complete
    NO_CHANGE -> no_change -> complete
  FILE -> ai_semantic_profiler -> branch_router
    -> existing KPI / Generic / Relational chains
    -> join_and_smoke_test -> auto_provision_superset
```

Each API business task calls the existing orchestration CLI through an argv
subprocess, not a shell. Credential/source values are passed through environment
variables; the task only returns nonsecret outcomes. The CLI is explicitly put
in receipt mode with `--receipt-dag-id universal_lakehouse_pipeline`.
Its run identity is `universal_lakehouse_pipeline::<Airflow run_id>` so a manually
reused run ID on the old API DAG cannot reuse the same dbt job/candidate.

The API smoke uses the existing strict registered-output command: all outputs
in the dbt contract are queried (both Learning Fact/Mart and Teaching Fact).
It does not use the legacy shared file smoke, whose error handling remains
unchanged in this checkpoint. Thus no claim is made to have repaired the file
branches' existing smoke behavior.

API completion requires a terminal run receipt, and for COMMITTED input, a
published Gold runtime state. It returns `UPDATED` or `NO_CHANGE`,
`published_by_this_run`, dataset ID and the existing dashboard slug in XCom.
It does not auto-provision generic charts or change the UI. Future API polling
must explicitly consume this result; the current API UI still calls the old DAG.

Completion has NONE_FAILED_MIN_ONE_SUCCESS and depends on the API smoke and
no-change endpoints. Inactive paths may skip, but failed/upstream-failed paths
cannot turn into a successful completion. File and API terminal paths are
separate; a successful no-change run is not evidence of a new Gold build.

Both supported Registry entries require Gold and the current worker contract.
Unknown datasets or incomplete Gold configurations fail; there is no implicit
"skip Gold on error" behavior. No-Gold support for future registered datasets
requires an explicit capability contract; this checkpoint does not invent one.

## Per-run Bronze receipt

`ApiRunReceiptStore` stores one Ozone JSON document under
`orchestration/api_runs/<SHA256 of dag/run/dataset identity>.json`.
Fields are contract version, DAG/run/dataset IDs, source URL SHA256, status,
batch ID, Bronze object key, record count and checkpoint version after ingestion.
No credential is stored. Source fingerprints bind configuration, not a proof of
immutability of all remote API data.

1. Persist STARTED before starting ingestion/Spark.
2. Ingestion uses the existing incremental fetch, Bronze write and checkpoint.
3. Persist COMMITTED only from a consistent returned ingestion/checkpoint/Batch
   result; persist NO_CHANGE with no batch, even if an older checkpoint exists.
4. Validate Bronze and process Silver use this run's committed batch. They never
   fall back to latest when the receipt is missing, malformed or noncommitted.
   Bronze validation also checks the recorded row count.
5. A terminal ingestion retry reuses its receipt without fetching/writing again.
   A changed source URL or incompatible receipt is refused.

The legacy API DAG does not supply the new flag and retains its original batch
selection and exit-99 no-change behavior. Universal receipt-mode ingestion
returns normally on NO_CHANGE so its explicit branching task can record it.

## Recovery and safety limits

- STARTED left by interruption is ambiguous. It may precede Bronze/checkpoint
  commit or follow it if final receipt persistence failed. Retry stops instead
  of inferring ownership from the current checkpoint. Preserve evidence and
  plan controlled recovery. This is not automatic ingestion replay support.
- A terminal receipt is immutable to a different batch/outcome. Receipt storage
  is not a distributed CAS/lock and must not be used with overlapping writers.
- Silver processing still uses the current processors with merge_to_main=True.
  Setting GOLD_TARGET_REF to a sandbox protects Gold publication only, not
  Bronze/checkpoints/Silver. A live sandbox requires isolated storage/catalog
  and checkpoint configuration for the entire route, approved separately.
- Gold snapshot/head guards, failed worker recovery limitations and artifact
  retention rules remain those of the existing dbt runtime.
- Failure after watermark advancement is not fixed by starting a new DAG run;
  that run can legitimately NO_CHANGE. Do not reset checkpoints to force a test.

## Approved files (8)

| File | Responsibility |
|---|---|
| lakehouse/dags/universal_lakehouse_pipeline.py | Input branch, complete API chain, strict API terminal path |
| lakehouse/spark/universal_input_contract.py | API/file contract and safe routing envelope |
| lakehouse/spark/api_run_receipt.py | Run-to-batch Ozone receipt and validation |
| lakehouse/spark/api_dataset_orchestration.py | Explicit receipt-mode execution, legacy compatibility |
| lakehouse/spark/tests/test_universal_api_flow.py | Contract, routing, graph, failure and no-change tests |
| lakehouse/spark/tests/test_api_run_receipt.py | Storage/identity/batch/partial-persistence tests |
| lakehouse/spark/tests/test_api_dataset_orchestration.py | Pinned batch, receipt retry and legacy regression tests |
| docs/universal-api-integration.md | This contract and operating boundary |

## Acceptance sequence

Implementation verification on 2026-10-27: **91 selected unit tests PASS** in
the existing Airflow environment. The suite covers Universal contract/graph,
receipt persistence and drift, orchestration compatibility, strict multi-output
smoke failure, old API DAG graph, dbt runtime/result gates, Teaching contract and
tabular file routing. Storage/business subprocesses are mocked. Syntax checks
and `git diff --check` also passed. No live API/Silver/Gold workload was run.
Airflow's existing schedule_interval deprecation warnings remain unchanged.

First run offline/unit tests with storage, HTTP and subprocess business execution
mocked. Then review sandbox configuration before any live run. B requires both
datasets' same-snapshot outputs, mandatory tests and parity; C requires separate
KPI/Generic/Relational and no-Gold regression acceptance. No successful unit suite
alone establishes B/C live acceptance.

For D, stop new API DAG submissions, drain queued/running executions, switch
backend trigger/polling and frontend Airflow links to Universal, verify UI and
existing dashboards, then pause the old API DAG. Pausing alone does not stop an
already running DAG. Preserve the old path for reviewed rollback; do not allow
both ingestion paths to write concurrently during the transition.

## Standalone sandbox preparation (additional approved five-file scope)

`docker-compose.universal-api-sandbox.yml` is a standalone Compose file, not an
overlay for the application stack. Each plan owns a unique project
`lakehouse_universal_sandbox_<tag>` and bucket `universal-api-sandbox-<tag>`.

| Component | Isolation |
|---|---|
| Nessie 0.104.5 | Separate IN_MEMORY instance; no application JDBC database |
| Trino 435 | Separate container/catalog bound to sandbox Nessie and bucket |
| dbt worker | Same pinned image, SQL and 512 MiB limits; separate job directory |
| Airflow test runner | Existing custom image, fresh local SQLite metadata, no scheduler/webserver |
| API mock | Separate container, frozen source fixtures, sandbox-only token |
| Ozone | Existing S3 Gateway, dedicated new bucket; no production object writes |

No host ports, application volumes or application `.env` mounts are added.
The worker/Trino/runner attach to the existing storage network only to reach
Ozone (and read the application catalog for the before/after audit). This is
logical storage/catalog isolation, not a security boundary denying all access
to the application network. Only one Universal sandbox project is allowed at
a time to avoid shared-network service-name collisions. Ordinary application
users should avoid changing datasets during the audit window; an external
main/checkpoint change causes the audit to stop, not silently repair it.

The shared Spark factory now derives its default warehouse from S3_BUCKET_NAME.
Its ordinary default remains `s3a://university-lakehouse/iceberg-warehouse`.
This change is necessary because a Gold target ref alone does not isolate the
current Silver processors, which merge to main. In the sandbox, main is the
separate Nessie instance's main and all data belongs to its dedicated bucket.

### Prepare only (default; no Docker or bucket operations)

```powershell
python scripts/verify_universal_api_sandbox.py --prepare
```

Output: `UNIVERSAL_SANDBOX_PLAN=.../plan.json`. Preparation copies only the two
small mock JSON fixtures and the two pinned old Gold source blobs into the
ignored runtime directory. It does not restore old processors into application
source or copy the repository. Initial fixtures must contain 1-100 unique,
active rows per dataset. Independent reference blobs are extracted byte-for-byte
from commit b3fd26a9c4abc45fa3004008be5e660c47f04798 and checked against the
previous Step 4 hashes. Only their pure transform functions are invoked later.

Defaults for the existing infrastructure are network `lakehouse-network`, S3
endpoint `http://demo-ozone-s3g:9878`, audit Nessie URL
`http://demo-nessie:19120/api/v1`, production bucket `university-lakehouse`.
Override these only when preparing a plan, after checking actual infrastructure.
No credentials are saved in plan.json: it contains a generated mock-only key.
The script reads existing S3 credentials from environment or the local .env
without modifying it. Environment values take precedence. No credentials are
printed. Do not upload raw runtime logs without checking them for sensitive data.

### Read-only configuration preflight

```powershell
python scripts/verify_universal_api_sandbox.py --check --plan <PLAN_PATH>
```

Checks source/fixture hashes, project ownership, existing network, required local
images and Compose config --quiet. There is no pull/build or service startup.
Missing images stop the check; obtaining images is a separately reviewed action.
Credentials exist only in process/container environments, not generated catalog
properties (those use Trino environment references).

### Live run - only after separate approval

```powershell
python scripts/verify_universal_api_sandbox.py --run --plan <PLAN_PATH>
```

This explicitly creates five sandbox containers and their own network, one
dedicated Ozone bucket, sandbox Gold namespace and local SQLite metadata.
It initializes/checks the Java/Spark metadata path, worker readiness, then uses
Airflow 2.9.2 DAG.test to execute the real task graph sequentially. It does not
trigger the existing application Airflow server or run a second scheduler.

The bounded sequence is two positive dataset runs followed by two NO_CHANGE
runs. Positive runs require all business tasks success, 13/15 worker tests,
zero fixture quarantine, exact Silver fixture counts and independent Fact/Mart
schema/value/lineage parity. Generated Gold timestamp values are excluded;
float comparison uses absolute 1e-9 / relative 1e-12 tolerance.
NO_CHANGE must skip all transformations, submit no job, and leave the sandbox
catalog head and checkpoint fingerprints unchanged. Inactive file branches
must be skipped. The audit compares application main head and both application
checkpoint fingerprints before/after; UNKNOWN or changed evidence is not PASS.
This is functional acceptance, not a performance benchmark.

The plan is single-use. Failures retain logs, artifacts and resources; there is
no automatic workload retry, resource increase or cleanup. Source drift requires
a fresh plan. Nessie is intentionally in-memory: stopping/restarting it loses
its catalog, so preserve report evidence before cleanup and do not reuse it.

### Owned cleanup - explicit and bounded

```powershell
python scripts/verify_universal_api_sandbox.py --cleanup --plan <PLAN_PATH>
```

Cleanup checks project/service labels plus worker and local DAG states, refuses
active jobs, and removes only the plan's sandbox containers/network. It never
uses prune, --volumes, --remove-orphans or deletes application containers.
The sandbox bucket, SQLite/logs, fixtures and audit artifacts are retained.
Bucket reclamation is a separate reviewed operation, not automatic cleanup.
After successful cleanup, cleanup.json records retained resources and removal
verification. Live cleanup and service startup remain untested until approved.

Preparation verification on 2026-10-27: **97 selected unit tests PASS**, including
the six sandbox isolation/configuration tests. Read-only Docker image/network
inventory and Compose configuration validation PASS for plan
`.runtime/universal-api/sandbox/a375bbff74/plan.json` (30 rows per dataset).
No sandbox services or bucket were created, and no live DAG was executed.
This preflight does not establish runtime correctness of the sandbox; that is
the next explicitly initiated acceptance run.

### Entrypoint correction after the first attempt

Attempt a375bbff74 stopped during init. Runner container logs showed Airflow's
entrypoint interpreting `sleep infinity` as `airflow sleep infinity` and exiting
2. The concurrent docker exec reported 137; container OOMKilled was false.
This evidence identifies an entrypoint failure, not a basis for increasing RAM.
The runner command now uses `bash -c "exec sleep infinity"`. The host waits for
the runner's PID-1 child to reach that idle command before executing init;
early exits retain runner-startup.log. Cleanup also permits a pre-init SQLite
file without a dag_run table, while still refusing active runs if the table exists.

Seven dependency-light sandbox unit tests PASS locally after this correction,
including both new entrypoint tests; syntax and diff checks PASS. The full
Airflow/PyYAML suite could not be rerun because Docker Engine was unavailable.
The old attempt and audit UNKNOWN are retained; do not rerun its single-use plan.
Start Docker, explicitly clean up that owned project, prepare/check a fresh
plan, then initiate the next run. No sandbox was restarted by this code fix.

### Dynamic catalog store correction

Attempt 467014f7e9 reached API Bronze/Silver and prepare_gold, then failed at
process_gold before dbt model execution. Query 20261027_081611_00002_4wfem
reported CATALOG_STORE_ERROR. Trino logs identified its catalog properties
temporary file as a read-only filesystem: the generated /etc/trino/catalog
directory had incorrectly been mounted read-only.

Only the plan-owned generated catalog directory is now writable, as required
by Trino's FileCatalogStore for CREATE/DROP CATALOG. config.properties and
application source mounts remain read-only. A pre-init check verifies ownership,
mount RW status and actual write/delete of a non-properties probe file; it
cannot probe the application's catalog directory. Failures retain
catalog-store-preflight.log. No SQL, credentials, JVM or memory limit changed.

The full selected suite passed 101 tests after these fixes. The failed run's
audit.json confirms application main and both checkpoint fingerprints unchanged.
Retain this run's evidence/bucket, clean its owned containers and use a fresh
plan. Sandbox live acceptance is still pending; this is not a successful build.

## Quy ước task dbt trong Universal — 2026-11-06

Trong cả `api_flow` và `kpi_flow`, bốn task Gold được đặt tên:
`dbt_prepare_gold` → `dbt_process_gold` → `dbt_validate_gold` → `dbt_publish_gold`.
Tiền tố bao gồm cả các bước chuẩn bị/công bố thuộc vòng đời dbt; không có nghĩa
mọi bước đều trực tiếp chạy SQL model. Bronze, Silver, routing, smoke và Superset
giữ tên hiện tại. DAG `api_dataset_pipeline` cũ đang pause giữ nguyên task ID.

Chỉ task ID thay đổi; CLI command, op_kwargs, công thức, thứ tự task, trigger rule,
run ID và đường dữ liệu giữ nguyên. XCom KPI dùng `kpi_flow.dbt_publish_gold`.
Backend polling ưu tiên tên mới nếu xuất hiện, hỗ trợ tên cũ cho lịch sử; UI nhận
cả hai cách đặt tên. Không đổi tên các task instance lịch sử trong metadata DB.

Triển khai khi không có lượt queued/running; pause Universal trong lúc cập nhật,
kiểm tra import/Graph rồi khôi phục trạng thái pause ban đầu. Không clear một
lượt lịch sử để chuyển nó sang tên mới; cần dùng lượt mới nếu muốn kiểm chứng.
Các plan sandbox đã chuẩn bị trước lần đổi code này cần được prepare lại để khớp
fingerprint và bản snapshot DAG mới. Cleanup plan cũ vẫn dùng plan cũ của chính nó.

Kiểm chứng đổi tên: 36 kiểm thử backend/UI classifier PASS; bộ Graph/regression
chạy 64 tests, 63 PASS và 1 expected failure đã biết của suy luận khóa `amount_paid`.
Bộ regression phải có baseline pin `f3856c5`; chạy thiếu baseline không phải kết quả
kiểm chứng hợp lệ. Không chạy workload hay trigger DAG trong bước đổi tên.
