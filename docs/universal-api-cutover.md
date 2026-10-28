# Universal API cutover

## Current acceptance — 2026-10-28

The requested shared-router graph and the agreed D2/D3 functional transfer are
accepted. API/graph unit tests passed 29/29; backend/UI classifier tests passed
23/23; frontend build passed. Regression passed 38 tests with one explicitly
known `amount_paid` expected failure and no new failures.

Revised-graph API sandbox [8b476d1560](../.runtime/universal-api/sandbox/8b476d1560/report.json)
and file sandbox [f6b3ceede0](../.runtime/universal-api/sandbox/f6b3ceede0/report.json)
passed, including application main/checkpoint audits. Both cleanup receipts
passed; their buckets and evidence remain retained. Details and evidence links
are in [universal-regression.md](universal-regression.md).

D3 evidence is user-provided screenshots and explicit confirmation, distinct
from the machine-readable sandbox results. The live screenshots show:

- The requested router -> api_flow -> shared smoke -> shared dashboard path.
- Learning Outcomes: the program `KIEM THU UI D3 28-10-2026` appears with GPA 3.20,
  matching the prepared second-semester fixture.
- Teaching Progress: 36 tracking records, 21 classes, minimum progress 65%, and
  `UI-D3-20261028-C02` at 95%. The existing 96% maximum correctly remains higher.
- A NO_CHANGE graph skips transformation/build/publication and still completes
  the shared smoke/dashboard. The user explicitly confirmed repeat sync for
  **both datasets** returns NO_CHANGE.

No live Run IDs were supplied with these screenshots. This record does not
claim independent live verification of every metric, unchanged live catalog
hashes during repeat sync, or a recorded no-build receipt for each live run.
Those invariants were verified separately in the API sandbox.

Known issues remain: `amount_paid` key inference, and accented/unaccented demo
unit names splitting the same unit into two chart groups. No code/data fix for
these issues is included in this documentation update. Keep the legacy API DAG
paused; manual concurrent triggering remains outside the supported cutover mode.
This functional acceptance is not a production scalability or performance claim.

## Graph correction — implemented and subsequently validated

API now follows profiler -> branch_router -> api_flow -> shared
join_and_smoke_test -> auto_provision_superset. The API-specific smoke task and
the extra root validation/router tasks were removed. Input validation remains
inside the first callable; registered API routing never invokes AI.

Backend target, API trigger/polling contract and existing API dashboard slugs
are unchanged. UI's report-check stage now includes shared smoke/dashboard
(with the unprefixed legacy smoke still recognized for old runs). Under
NO_CHANGE only transform/Gold phases are shown as not needed; the shared
report-check stage shows its actual task result.

Keep the legacy API DAG paused. Revised checks and subsequent user-run UI
acceptance are recorded above. Do not clear/retry old runs across a graph change;
use new runs and fresh sandbox plans for future revisions. Implementation itself
ran no tests/build/workload, as requested; the user subsequently executed them.
Earlier D1/D2 records below are historical and should not be mistaken for the
revised graph's evidence.

## D1 — Code preparation (2026-10-27)

Scope is five approved files. No runtime environment file, DAG pause state,
container or production data is changed by this implementation step.

| File | Change |
|---|---|
| `backend/core/config.py` | Default API target becomes `universal_lakehouse_pipeline`; explicit `AIRFLOW_API_DAG_ID` still overrides it. |
| `backend/api/routes/api_sources.py` | Universal trigger includes `input_type=registered_api`; returns actual target DAG; status accepts an allowlisted `dag_id`; exposes `NO_CHANGE`/`COMMITTED` when supported by successful tasks. |
| `frontend/src/pages/ApiConnection.jsx` | Poll the returned DAG/run, link Airflow to that run, recognize `api_flow.*`, show skipped processing for `NO_CHANGE`, retain existing API dashboards. |
| `tests/test_api_source_metadata.py` | Mocked trigger/status/history/error/credential tests plus actual UI stage-classifier execution with Node. |
| This document | Cutover, evidence, rollback and remaining acceptance. |

### API compatibility

Existing sync/run/status HTTP paths are retained. Trigger credentials are still
read from the owned source profile or explicit credential; the response never
includes the source token. Universal receives dataset ID, URL, token and the
registered API discriminator. An explicitly configured legacy target keeps its
old request contract during D1.

New status requests send `?dag_id=<returned DAG>`. Only the Universal and legacy
API DAG IDs are accepted. A pinned request never falls back to another DAG.
For old clients without `dag_id`, the backend searches both known DAGs; a run
found in both returns 409, requiring an explicit DAG. Missing runs return 404;
Airflow/task API failures do not become successful empty task lists. Upstream
error bodies are not relayed because they may include request credentials.

UI grouping recognizes Universal namespaced tasks and old unprefixed tasks.
Gold includes prepare/build/validate/publish. A successful no-change path shows
the source check complete and later phases as not needed; it does not claim a
new Gold publication or force dashboard refresh. Existing configured dashboard
slugs for Learning Outcomes and Teaching Progress remain in use.

The target default is a **code change**, not a delayed activation flag. Restart
or auto-reload of a backend without an explicit legacy environment override can
activate Universal immediately. Until D2, do not initiate new syncs through a
backend that has loaded this default. Environment overrides must be checked in
the actual backend process, not inferred from a `.env.example` file.

## D2 — Controlled runtime transfer

1. Stop initiating new API syncs during the transfer window. Check both DAGs
   for queued/running runs, including manually triggered runs.
2. Let all legacy runs finish; pausing alone does not cancel existing runs.
   Pause `api_dataset_pipeline` and verify no queued/running legacy run remains.
3. Verify Universal DAG import/readiness, dbt worker readiness, Ozone/Nessie
   configuration and that the API branch uses the validated dbt lifecycle.
4. Explicitly set the backend process target
   `AIRFLOW_API_DAG_ID=universal_lakehouse_pipeline`, then restart/reload the
   backend in the agreed window. Deploy/reload the matching frontend.
5. Keep the legacy DAG paused. Do not delete it or manually trigger its tasks.
   Restrict operational triggering to the Universal path during acceptance.

This is a controlled operational exclusion, **not a cross-DAG dataset lock**.
The code does not prevent an operator from manually starting/unpausing the old
DAG. If both routes must remain executable concurrently, a separate locking
design is required before allowing that operating mode.

## D3 — UI and dashboard acceptance (completed in agreed scope)

The user completed the checks and supplied the evidence summarized above.
The list below is retained as the repeatable acceptance procedure, not a list
of currently pending tasks. The documented evidence limits still apply.

- For each registered dataset, introduce an approved bounded source change,
  initiate sync from its API profile and confirm the returned DAG is Universal.
- Confirm `api_flow` is selected and file branches are skipped. Observe real
  prepare/build/tests/validation/publication/smoke completion. Preserve the run
  ID, worker result and relevant audit evidence.
- Open the existing Superset dashboard and verify the expected new records or
  measures through Trino. A green DAG or iframe reload alone is insufficient.
- Sync the unchanged source again. Confirm `NO_CHANGE`, no new dbt build or Gold
  publication, and correct UI messaging with the existing dashboard retained.
- Confirm a historical legacy run is still readable when its DAG ID is supplied.
- Verify no legacy run was active during Universal writes. Do not declare full
  transfer complete until both datasets and dashboard checks pass.

The C2 file regression established metadata-package creation only; it did not
test live Superset import/UI. API dashboards here are pre-existing dashboards,
not new Generic dashboard bundles.

## Rollback

Stop new sync requests, wait for Universal runs to finish and pause Universal
before changing the backend target to the legacy DAG. Verify the old DAG's
compatibility with current Gold/runtime before unpausing it. Do not enable both
writers at once. Rollback does not mean resetting Nessie or deleting tables.
Historical polling remains tied to the recorded DAG regardless of target changes.

### D2 execution record — 2026-10-27

- Before transfer: both DAGs unpaused, zero queued/running runs, zero DAG import
  errors. Existing dbt worker readiness passed packages, Trino 435/SELECT 1,
  Nessie config GET and Ozone bucket HEAD.
- Paused `api_dataset_pipeline`; a fresh metadata read confirmed it paused,
  Universal unpaused and zero active runs. The pause CLI displayed an old state;
  the persisted metadata check is the verification used here.
- Backend/frontend were stopped. Before startup, database read checks found
  zero DOWNLOADING import files and zero pending import-created outbox events.
- Started backend with explicit process environment
  `AIRFLOW_API_DAG_ID=universal_lakehouse_pipeline`; startup assertion/log confirms
  the imported route module uses that target. No `.env` file changed.
- Started matching Vite frontend at `http://127.0.0.1:3000`; backend at
  `http://127.0.0.1:8000`. Both returned HTTP 200; backend startup completed.
  Process records and logs are in `.runtime/universal-api/d2/`.
- No DAG/pipeline trigger was sent. D3 dataset sync, NO_CHANGE and live dashboard
  acceptance remain NOT RUN. HTTP 200 alone does not establish UI acceptance.

These are local background processes, not installed Windows services. Future
backend launches must retain the Universal target, and the old DAG must stay
paused. Do not start a second backend/frontend on the same ports.

## D1 validation

Backend tests use mocked Airflow HTTP calls and fake DB sessions; no DAG or
live pipeline is executed. Frontend production build output is directed to
`.runtime/universal-api/d1/frontend-build`, not deployed. Local pytest tooling
is isolated in `.runtime/universal-api/d1/test-deps`, leaving backend venv
dependencies unchanged.

- `tests/test_api_source_metadata.py`: **23 passed**, including six Node-driven
  cases exercising the real frontend stage-classifier function within one test.
- Frontend Vite production build: **PASS** (1860 modules transformed).
- `git diff --check`: **PASS**.
- At D1 completion, D2/D3 had not run. D2 was subsequently executed as recorded
  above; D3 was subsequently accepted from user UI evidence and the user's
  explicit both-dataset NO_CHANGE confirmation on 2026-10-28.

Local repeat command (pytest is deliberately not installed into backend venv):

```powershell
$env:PYTHONPATH = (Resolve-Path .runtime/universal-api/d1/test-deps).Path
$env:PYTHONDONTWRITEBYTECODE = '1'
backend/.venv/Scripts/python.exe -m pytest tests/test_api_source_metadata.py -q -p no:cacheprovider
```
