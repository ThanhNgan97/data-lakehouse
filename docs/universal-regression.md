# Universal regression and acceptance

## Shared-router revision — accepted 2026-10-28

The graph now keeps the original four-branch architecture: profiler -> router
-> API/KPI/Generic/Relational -> shared smoke -> dashboard. Validation is inside
the profiler callable; no standalone validation/input-router nodes remain.
API routing bypasses AI inside that callable, not by creating an extra DAG path.

Implementation was handed to the user without running tests. The user then ran
the revised checks and supplied UI evidence. Final results for this revision:

| Check | Result | Evidence |
|---|---|---|
| API/graph unit tests | 29/29 PASS | User-provided unittest output |
| Offline regression | 38 PASS, 1 known expected failure | [report](../.runtime/universal-api/regression/aca3b59714/report.json) |
| Backend/UI classifier | 23/23 PASS | User-provided pytest output |
| Frontend build | PASS, 1860 modules | User-provided Vite output |
| API sandbox | Both datasets UPDATED + NO_CHANGE PASS | [report](../.runtime/universal-api/sandbox/8b476d1560/report.json) |
| API cleanup | PASS; bucket/evidence retained | [cleanup](../.runtime/universal-api/sandbox/8b476d1560/cleanup.json) |
| File sandbox | All four cases PASS | [report](../.runtime/universal-api/sandbox/f6b3ceede0/report.json) |
| File cleanup | PASS; bucket/evidence retained | [cleanup](../.runtime/universal-api/sandbox/f6b3ceede0/cleanup.json) |
| D3 live dashboards | User screenshots show both fixture datasets | Conversation evidence; see cutover record |
| D3 unchanged-source repeat | Both datasets NO_CHANGE | Explicit user confirmation |

The offline report records zero unexpected failures/errors/skips, no guard
violations, and unchanged source during execution. The single expected failure
is `amount_paid` being inferred as a business key; it remains unresolved.

API sandbox details: Learning Outcomes built two models and passed 13 tests;
Fact parity 32 rows and Mart parity three rows. Teaching Progress built one
model and passed 15 tests; Fact parity 32 rows. Both NO_CHANGE runs reached the
shared smoke/dashboard without another build/commit or checkpoint change.
Both datasets returned the existing dashboard slug (`USE_EXISTING`, no import).

File parity covered all five KPI Gold outputs, Generic Gold (four rows) and
Relational Gold (two rows). Silver-only preserved four input rows and created
no Gold. No API worker job was created. Both sandbox audits passed for unchanged
application Nessie main/checkpoints. File dashboard acceptance was metadata/ZIP
only; subsequent D3 screenshots cover the two existing API dashboards, not live
Generic dashboard import or all file dashboards.

The following requirements are covered by the updated tests/sandbox checks:

- Single root profiler, four router targets, four shared-join upstreams.
- API validation before any AI/staging action; no credentials in XCom.
- COMMITTED and NO_CHANGE both reach shared smoke/dashboard; NO_CHANGE does not
  build/publish, but smoke must verify the already published Registry outputs.
- Shared API dashboard returns existing slug and never imports Generic charts.
- Failure, missing/mismatched completion or failed smoke blocks dashboard success.
- All four one-success/three-skipped combinations permit the join; failed and
  all-skipped combinations do not.
- File processing, parity, Silver-only and real API dbt tests remain required.

For future revalidation, run the checks and prepare **fresh** sandbox plans.
Completed plans above are evidence, not reusable execution plans:

```powershell
docker cp scripts/verify_universal_api_sandbox.py demo-airflow-scheduler:/tmp/revised-universal-sandbox.py
docker cp docker-compose.universal-api-sandbox.yml demo-airflow-scheduler:/tmp/revised-universal-sandbox.yml
docker exec -e PYTHONDONTWRITEBYTECODE=1 -e PYTHONPATH=/opt/airflow/spark:/opt/airflow/spark/tests -e UNIVERSAL_SANDBOX_SCRIPT=/tmp/revised-universal-sandbox.py -e UNIVERSAL_SANDBOX_COMPOSE=/tmp/revised-universal-sandbox.yml demo-airflow-scheduler python -m unittest test_universal_api_flow
python scripts/verify_universal_regression.py
python scripts/verify_universal_api_sandbox.py --prepare --suite api
# Use the newly printed plan path, not a previous plan:
python scripts/verify_universal_api_sandbox.py --check --plan <new-api-plan.json>
python scripts/verify_universal_api_sandbox.py --run --plan <new-api-plan.json>
python scripts/verify_universal_api_sandbox.py --cleanup --plan <new-api-plan.json>
python scripts/verify_universal_api_sandbox.py --prepare --suite files
python scripts/verify_universal_api_sandbox.py --check --plan <new-files-plan.json>
python scripts/verify_universal_api_sandbox.py --run --plan <new-files-plan.json>
python scripts/verify_universal_api_sandbox.py --cleanup --plan <new-files-plan.json>
```

Run the D1 backend/UI stage-classifier tests using the command in
`universal-api-cutover.md`, and build the frontend yourself before UI acceptance.
These commands are instructions, not recorded execution results.

Do not run both sandboxes concurrently. The API acceptance runner now requires
profiler/router and both shared terminal tasks to succeed for every API case,
and checks `USE_EXISTING`, dataset identity, update status and `imported=false`.
The file runner no longer expects the removed nodes. No runtime environment,
service state, business SQL or resources were changed by the graph correction.

### D3 evidence limits and remaining issues

The user supplied screenshots of the corrected API graph, the NO_CHANGE branch,
Learning Outcomes fixture GPA 3.20, and Teaching Progress totals of 36 rows/21
classes with a 65% minimum and the new C02 record at 95%. They then explicitly
confirmed repeat sync for both datasets returns NO_CHANGE. Live Run IDs were
not supplied with these screenshots; no live Run IDs or additional automated
data comparisons are invented here. Sandbox NO_CHANGE evidence separately
verifies no new build/commit/checkpoint change in that isolated environment.

Teaching fixtures use both `Don vi gia lap 01` and `Đơn vị giả lập 01` for the
same unit code; charts grouped by name split those labels. This data-label issue
and the `amount_paid` inference issue remain open. No production performance,
large-scale reliability or concurrent cross-DAG writer guarantee is implied.

## Historical checkpoint records

The older C1/C2 statuses below describe earlier checkpoints and graphs. Their
pending/not-run statements are historical, superseded by the revision results
above, and are not additional current acceptance gates.

## Scope

Offline checks before live phase C2. No DAG/task processing, Spark session,
Nessie/Ozone writes, SQL metadata mutations, AI request or dashboard import.
Only temporary local fixture files and regression evidence are created.

Approved new files:

- lakehouse/spark/tests/test_universal_regression.py
- scripts/verify_universal_regression.py
- docs/universal-regression.md

## Run

```powershell
python scripts/verify_universal_regression.py
```

The script uses the existing demo-airflow-scheduler container. Override with
--container only for another existing compatible Airflow environment. It does
not start/build/restart containers or trigger an Airflow server. It copies the
runner, one test module and a pinned pre-Universal DAG source blob to an owned
/tmp test directory. Application Airflow metadata is not used; the test process
overrides its connection to a dedicated temporary SQLite path required by
Airflow, and SQLAlchemy connection attempts are blocked. No metadata DB is used.

The baseline is commit f3856c5 (API dbt integration before Universal changes).
Source fingerprints before/after, baseline SHA256, receipts and logs are retained
under .runtime/universal-api/regression/<tag>/. No Git mutation is performed.

## Checks

| Area | C1 evidence |
|---|---|
| KPI | Document/structured routing and unchanged CLI task commands |
| Generic | Routing, SQL MERGE contract (newer-only, optional soft-delete), tabular column profiling |
| Relational | Routing, existing manifest/key/relationship/semantic unit tests |
| Branch convergence | Actual Airflow TriggerRuleDep evaluation with fake finished TIs and no DB access |
| Dashboard | Deterministic metadata/bundle generation with Trino schema lookup mocked; no import |
| File/API boundary | Registered-schema file refused explicitly; no substitution of old API Bronze batch |
| No Gold | Existing unsupported contract/fallback behavior characterized, not accepted as support |

External network/HTTP, PostgreSQL, S3 client creation, subprocess and Spark
session creation are blocked while loading/running the selected tests. A blocked
attempt counts as a guard violation even if production code catches its exception.
Local document/Excel/Parquet fixture handling is allowed in temporary directories.

Existing dataframe-heavy Generic Silver suites are deliberately deferred because
they start Spark. The old broad AI pipeline test is not used wholesale: its
backend test can return normally when backend imports are missing, which must
not be presented as a verified PASS. Missing test dependencies/skips are instead
reported as INCOMPLETE. No C2 parity result is inferred from these unit checks.

## Known gaps: do not count as passing capabilities

Three expected-failure tests expose existing behavior, rather than silently skipping:

1. Shared file smoke currently swallows output query failures in non-relational
   paths. It can succeed without queryable output. Its body is compared with the
   pinned baseline so this is distinguished from a new Universal API regression.
2. Missing Gold target currently falls back to a KPI Gold table. RoutingDecision
   requires a Gold target string; Generic may nevertheless skip Gold when no
   valid dimensions exist. There is no coherent accepted Silver-only lifecycle.
3. The deterministic router ID regex treats the suffix `id` in `amount_paid`
   as an identifier. This numeric field is then inferred as a business key and
   omitted from metrics. The router source matches the pre-Universal baseline;
   this is an additional pre-existing heuristic issue, not repaired in C1.

Expected failures are recorded as known_gap, not passed. If their behavior starts
passing, the suite reports review_required so the expectation must be reviewed.

Statuses distinguish C1_PASS_WITH_KNOWN_GAPS, C1_UNIT_PASS, INCOMPLETE and failures.
A zero exit code for C1_PASS_WITH_KNOWN_GAPS does not mean all of phase C passed.

## C2 blockers requiring a separate change proposal

- Generic, KPI Gold and Predictive factories contain a fixed production bucket
  warehouse; they are not yet safe for the dedicated sandbox bucket.
- Generic preflight probes fixed postgres instead of an isolated configured host.
- File auto-provision targets the live Superset endpoint. C2 requires an isolated
  target or an explicitly bounded metadata-only check with import not claimed.
- The shared smoke/no-Gold gaps above need an agreed contract and acceptance
  criteria before claiming full C acceptance.

The runner records current source locations for the static blockers. It does
not repair them, change business formulas or start a live regression workload.
Keep the current API sandbox evidence separately; API PASS does not establish
KPI/Generic/Relational live output parity or no-Gold support.

## Results

Recorded 2026-10-27: **C1_PASS_WITH_KNOWN_GAPS**.

| Counter | Result |
|---|---:|
| Selected tests run | 30 |
| Passed | 27 |
| Expected failures / known gaps | 3 |
| Unexpected failures/errors | 0 |
| Skipped / unverified selected tests | 0 |
| Blocked external side-effect attempts | 0 |

All four actual Airflow trigger-rule tests passed using mocked DagRun/state
updates and fake finished upstream tasks. No metadata DB access was needed.
File branch CLI commands and shared smoke/provision function bodies match the
pinned DAG baseline. Router, merge helper, relational planner and Superset
provisioner source also match that baseline after line-ending normalization.
Fingerprints of reviewed sources remained unchanged during the final run.

Evidence: [report](../.runtime/universal-api/regression/691aebe6b3/report.json),
[test receipts](../.runtime/universal-api/regression/691aebe6b3/result.json),
[source fingerprints](../.runtime/universal-api/regression/691aebe6b3/source-sha256.json).
Evidence paths are local and excluded from Git. Earlier harness setup attempts
are retained separately and are not counted as final passing results.

No live pipeline, Spark session, AI/network/storage operation or dashboard import
was executed. C1 validates the bounded offline scope; **full phase C and C2 live
acceptance remain incomplete**. The three known gaps and isolation prerequisites
must be reviewed before choosing the next implementation scope.

## C2 implementation — prepared, live acceptance pending

Approved scope: the original ten C2 files plus
`lakehouse/spark/spark_bronze_to_silver.py` separately approved to replace two
fixed production-bucket paths. No business formula or API Gold model changed.

| Files | Purpose |
|---|---|
| `spark_generic_dynamic_processor.py` | Configured warehouse; explicit `auto`/`silver_only`; atomic output receipt tied to run and decision SHA256. |
| `spark_silver_to_gold.py`, `spark_predictive_analysis.py` | Warehouse follows `S3_BUCKET_NAME`. |
| `spark_bronze_to_silver.py` | Bronze reads and discarded-row writes follow the configured bucket. |
| `service_preflight.py` | Probe configured PostgreSQL host/port. |
| `universal_input_contract.py` | Validate file `gold_mode`; registered API cannot disable required Gold. |
| `universal_lakehouse_pipeline.py` | Verify completed Generic output receipt; fail smoke on missing/unqueryable outputs; remove unrelated KPI fallback; support explicit metadata-only Superset packaging. |
| `docker-compose.universal-api-sandbox.yml` | Private PostgreSQL under the file-regression profile, tmpfs PGDATA, no host port. Existing API suite remains available. |
| `scripts/verify_universal_api_sandbox.py` | `--suite files`: four real DAG cases, isolated source/output directory, private DB/catalog/bucket, output/reference comparisons, audit and ownership-controlled cleanup. |
| `test_universal_regression.py`, this document | Updated acceptance tests and operating instructions. |

### What the four cases verify

1. KPI: two native DOCX files, two quarters, four source rows. Run Bronze,
   Silver, Gold and predictive tasks; verify five Gold tables against pinned
   baseline functions and hand-check quarterly counts/sums.
2. Generic: four CSV rows; real Silver/Gold processing, sum(amount)=100,
   full output schema/value comparison against the baseline function.
3. Relational: three Parquet entities, two courses/four attendance rows/two
   departments. Real context inference and joins; expected attendance averages
   90/70; full Gold parity against the baseline function.
4. Explicit `silver_only`: four CSV rows; Silver values preserved, no Gold
   table, smoke queries Silver only, dashboard returns `NOT_APPLICABLE`.

The reference source is frozen from commit `f3856c5`, SHA256 recorded per file.
Only its transform functions receive the current sandbox Spark session; old
session factories are never called. Reference runs can overwrite table pointers
inside the private catalog. Actual output is first collected into bounded
in-memory frames; schema/order/types and all non-generated values are compared.
Excluded generated timestamp values: `_gold_updated_at`, `_gold_generated_at`,
`_context_ingested_at`, `thoi_gian_dong_goi_gold`, `thoi_gian_cap_nhat`,
`thoi_gian_du_doan`. These columns remain included in schema checks.
Relational source fixtures are restored only in the private bucket for the
reference read after the real smoke task archives them.

AI profiling is deterministic rule fallback for this regression, not a live
Gemini test. Superset generates real metadata/ZIP with column lookup against
`sb-trino`; both import entry points are prohibited by the harness. This is
**not dashboard import/UI acceptance**. No backend/UI cutover or production DAG
trigger is performed. `amount_paid` inference remains a separately recorded bug.

### Checks completed on 2026-10-27

- API/dbt regression: **99/99 unit tests passed**.
- C1/C2 offline selection: **39 tests, 38 passed, 1 expected failure**
  (`amount_paid`), zero unexpected failures/errors/skips/side-effect attempts.
  Evidence: [offline report](../.runtime/universal-api/regression/9991cf2ee6/report.json).
- Four fixture cases generated locally; native DOCX parser verified both
  quarters and all four KPI input values without AI/network/Spark.
- Live C2 DAG/Spark/parity/cleanup: **NOT RUN**; user runs the commands below.

### User execution

First clean up any preceding sandbox using its own plan, if it still has
containers. The runner deliberately rejects multiple sandbox projects sharing
the storage network. Cleanup retains that sandbox's bucket and evidence.
For the prior API sandbox (only if still present):

```powershell
python scripts/verify_universal_api_sandbox.py --cleanup --plan .runtime/universal-api/sandbox/3a6087e2b6/plan.json
```

Prepare a **new** file-regression plan; preparation starts no services:

```powershell
python scripts/verify_universal_api_sandbox.py --prepare --suite files
```

Use the exact `UNIVERSAL_SANDBOX_PLAN` printed above for each command:

```powershell
python scripts/verify_universal_api_sandbox.py --check --plan <plan.json>
python scripts/verify_universal_api_sandbox.py --run --plan <plan.json>
```

`--check` performs read-only image/network/Compose inventory. The pinned
PostgreSQL image must already exist; no automatic build/pull is attempted.
`--run` creates only owned sandbox services and executes the four small DAG
cases. It uses a private PostgreSQL upload-history table and local Airflow
SQLite, not the application's databases. A source/config/fixture change after
preparation requires a new plan. Failed attempts are not automatically retried.

Send `UNIVERSAL_SANDBOX_REPORT` for review, then run:

```powershell
python scripts/verify_universal_api_sandbox.py --cleanup --plan <plan.json>
```

Acceptance requires all four cases/parity checks, unchanged application Nessie
main/checkpoints, no API worker jobs, and successful ownership-scoped cleanup.
The preparation/check stage alone is not C2 PASS. The private Nessie `main`
is disposable; the application Nessie `main` is audited, never published to.

Prepared C2 plan: `.runtime/universal-api/sandbox/b74365bafc/plan.json`.
Compose syntax and the pinned PostgreSQL image were checked read-only.
Full readiness remains blocked while API sandbox `3a6087e2b6` is running
(five owned containers observed); no container was stopped by the implementation
work. After cleaning it up, use this prepared plan for `--check`, then `--run`.
Earlier preparation `b2b4b5a138` predates a final assertion update; do not run it.


## K3 KPI dbt change ? current regression expectations

Earlier sections record the Spark KPI baseline. The current approved KPI chain is
`ingest_bronze -> bronze_to_silver -> prepare_gold -> process_gold -> validate_gold -> publish_gold`.
Only its first two tasks execute Spark. Publication feeds the existing shared join.
Shared smoke requires this run's published five-table bundle; provisioning requires
its successful smoke result. Outer API/Generic/Relational routing is unchanged.

Run unit/graph tests without triggering a business DAG:

```powershell
docker exec demo-airflow-scheduler mkdir -p /tmp/kpi-k3-tests
docker cp lakehouse/dbt/service/result_gate.py demo-airflow-scheduler:/tmp/kpi-k3-tests/result_gate.py
docker cp scripts/verify_universal_api_sandbox.py demo-airflow-scheduler:/tmp/kpi-k3-tests/sandbox.py
docker cp docker-compose.universal-api-sandbox.yml demo-airflow-scheduler:/tmp/kpi-k3-tests/sandbox.yml
docker exec -e PYTHONDONTWRITEBYTECODE=1 -e PYTHONPATH=/tmp/kpi-k3-tests:/opt/airflow/spark:/opt/airflow/spark/tests -e UNIVERSAL_SANDBOX_SCRIPT=/tmp/kpi-k3-tests/sandbox.py -e UNIVERSAL_SANDBOX_COMPOSE=/tmp/kpi-k3-tests/sandbox.yml demo-airflow-scheduler python -m unittest test_kpi_gold_runtime test_dbt_gold_runtime test_dbt_result_gate test_universal_api_flow test_universal_kpi_flow -q
python scripts/verify_universal_regression.py
docker exec demo-airflow-scheduler airflow dags list-import-errors
```

73 unit tests passed; C1_PASS_WITH_KNOWN_GAPS and no DAG import errors were observed.
Full K3 execution is pending the NEW isolated `--suite files` run described in
`docs/kpi-dbt-integration.md`. This suite intentionally allows one namespaced KPI
dbt job and compares forecasts against chronological WMA rather than legacy
string-order forecasts. Generic/Relational/no-Gold must not submit dbt jobs.
Production dashboard import and actual UI remain outside this sandbox acceptance.
