<!-- DAY10_TEAM_ENTRYPOINT -->

# CTU IOC Data Lakehouse

## Purpose

This repository contains the reproducible development/demo environment for the CTU IOC data lakehouse.

Supported demo datasets:

- `education.learning_outcomes`
- `education.teaching_progress`

The clean-machine objective is to regenerate demo state from tracked source artifacts rather than copying runtime volumes or metadata from the main machine.

## High-level architecture

CTU IOC Mock API -> Airflow -> Spark Operator on Docker Desktop Kubernetes -> Bronze / Silver / Gold -> Iceberg / Apache Ozone / Nessie -> Trino -> Superset

PostgreSQL provides metadata databases used by platform services.

## Required tools

The verified development workflow currently requires:

- Git
- Docker Engine
- Docker Compose v2
- Docker Desktop Kubernetes
- kubectl
- Windows PowerShell 5.1 or a compatible PowerShell environment

WSL is not currently proven to be mandatory.

## Quick start (recommended)

On a clean Windows machine with Git and Docker Desktop installed:

```powershell
git clone <repo>
cd lakehouse
.\scripts\setup_team.ps1
```

`setup_team.ps1` creates and completes `.env`, starts the canonical
`newdirection` Compose project, initializes Apache Ozone, seeds the tracked
demo datasets, imports Superset assets, and runs the read-only verification.
The setup is complete only when it prints `SETUP_TEAM=PASS`.

For a machine that previously ran the MinIO-based demo, use the explicit
one-time reset mode. This removes only detected legacy runtime containers and
the `newdirection` demo volumes, so do not use it when local demo data must be
preserved:

```powershell
git switch develop
git pull --ff-only origin develop
.\scripts\setup_team.ps1 -Fresh
```

`.env` remains local runtime configuration and must not be committed. A Gemini
API key is optional for the core reproducibility check; add `GEMINI_API_KEY`
to `.env` when document AI profiling is required.

Historical Git exposure is not erased by removing a secret from the current working tree. Previously committed credentials require a separate rotation assessment.

## Compose invocation

Use project name `newdirection` and both Compose files:

```powershell
docker compose `
    -p newdirection `
    -f docker-compose.yml `
    -f docker-compose.mock-api.yml `
    up -d
```

Do not start a competing legacy Compose project for the same services and ports.

## Current host ports

| Service | Host port | Container port |
|---|---:|---:|
| Airflow webserver | 8080 | 8080 |
| Trino | 8081 | 8080 |
| Superset | 8088 | 8088 |
| CTU IOC Mock API | 8090 | 8000 |
| [University Mock API](mock-apis/uni_mock_api/README.md) | 8091 | 8000 |
| Nessie | 19120 | 19120 |
| Apache Ozone SCM | 9876 | 9876 |
| Apache Ozone OM | 9874 | 9874 |
| Apache Ozone S3 Gateway | 9878 | 9878 |
| Apache Ozone Recon | 9888 | 9888 |
| PostgreSQL | 5433 | 5432 |
| Kafka | 9094 | configured broker port |

## Host versus container endpoints

Host/browser access uses `localhost:<host-port>`.

Container-to-container communication uses Docker service DNS, for example:

- `s3g:9878`
- `nessie:19120`
- `trino:8080`
- `ctu-ioc-mock-api:8000`

Do not replace container DNS addresses with `localhost`.
Do not replace browser-facing localhost URLs with Docker service names.

## Readiness contract

Day 11 automation should wait for:

- PostgreSQL: `pg_isready`
- Airflow scheduler: `airflow jobs check --job-type SchedulerJob`
- Airflow webserver: `GET http://localhost:8080/health`
- Ozone SCM: `GET http://localhost:9876/`
- Ozone OM: `GET http://localhost:9874/`
- Ozone S3 Gateway: signed S3 request to `http://localhost:9878`
- Ozone Recon: `GET http://localhost:9888/`
- Ozone DataNodes: three registered nodes in `HEALTHY` state
- Nessie: `GET http://localhost:19120/api/v2/config`
- Trino: `GET http://localhost:8081/v1/info`
- Superset: `GET http://localhost:8088/health`
- Mock API: `GET http://localhost:8090/health`

## Superset reconstruction artifacts

Day 10 created secret-safe reconstruction candidates:

- `superset_exports/ctu_ioc_datasources.zip`
- `superset_exports/ctu_ioc_dashboards.zip`

Expected import ordering:

1. datasource/database metadata
2. dashboard bundle

Clean import rehearsal belongs to Day 11.

## Runtime state intentionally regenerated

Do not copy:

- PostgreSQL Docker volume data
- Apache Ozone Docker volume/object state
- Iceberg runtime state
- Nessie branch/history state
- Superset `superset_home` or `superset.db`
- Airflow historical DAG-run metadata

## Day 11 automation target

Day 11 is expected to implement:

- `scripts/bootstrap_team.ps1`
- `scripts/seed_demo.ps1`
- `scripts/verify_team_environment.ps1`
- `scripts/reset_demo.ps1`

## Hardware observations

### MEASURED ON MAIN MACHINE

During the Day 9 audit, the main development machine exposed approximately:

- 23.8 GB visible RAM
- approximately 25.2 GB free on the Windows system drive at the time of measurement

These are observations, not minimum requirements.

### MINIMUM REQUIRED

`TO BE MEASURED ON DAY 12`

## Security rules

Never commit:

- `.env`
- real passwords
- API keys
- access keys
- tokens
- generated credential files
- runtime Docker volume contents

`.env.example` is the canonical variable-name contract. It may contain known,
local-only demo defaults, but never real deployment credentials or personal
API keys. `setup_team.ps1` generates unique application secret keys in the
untracked `.env` file.

## Reproducibility principle

Target clean-machine flow:

clone -> create local .env -> start platform -> wait for readiness -> seed Learning + Teaching -> reconstruct Bronze/Silver/Gold -> import Superset artifacts -> verify environment

No existing Apache Ozone, Iceberg, Nessie, PostgreSQL, or Superset runtime state should be copied from the main machine.

<!-- DAY10_TEAM_REPRO_START -->

## Team Reproducibility

This repository contains the reproducible local Data Lakehouse demo workflow prepared for team handoff.

### Architecture

The demo stack uses Docker Compose with PostgreSQL, Apache Ozone, Nessie, Airflow, Trino, Superset, and the CTU IOC Mock API. PySpark compute runs as SparkApplication resources on Docker Desktop Kubernetes.
Demo state is reconstructed through source-controlled configuration and pipelines rather than by copying runtime volumes.

### Demo datasets

- `education.learning_outcomes`
- `education.teaching_progress`

Both datasets are triggered through the shared Airflow DAG `api_dataset_pipeline`.

### Required software

- Git
- Docker Desktop / Docker Engine with Compose v2
- Windows PowerShell 5.1 or newer

### Environment setup

Do not share another machine's `.env` file.

```powershell
Copy-Item .env.example .env
# Fill explicitly required local values in .env
```

The real `.env` is local-only and must not be committed.

### First run

```powershell
git clone <repo>
cd lakehouse
.\scripts\setup_team.ps1
```

The lower-level `bootstrap_team.ps1`, `seed_demo.ps1`, and
`verify_team_environment.ps1` scripts remain available for diagnostics and CI.
Team members should normally use `setup_team.ps1`.

### Local backend

After creating `backend/.venv` and installing `backend/requirements.txt`, start
the host backend with the repository environment automatically loaded:

```powershell
.\scripts\start_backend.ps1
```

### Bootstrap

```powershell
.\scripts\bootstrap_team.ps1
```

Bootstrap validates required tools and Compose, starts the stack, waits for readiness, checks Airflow DAG imports, and imports the tracked Superset assets.

### Seed

```powershell
.\scripts\seed_demo.ps1
```

The seed script triggers exactly Learning Outcomes and Teaching Progress through `api_dataset_pipeline` and verifies the expected eight tasks.

### Verify

```powershell
.\scripts\verify_team_environment.ps1
```

Verification is read-only. It checks services, Airflow, Learning and Teaching data through Trino, and the required Superset inventory.

### Reset / retry

```powershell
.\scripts\reset_demo.ps1 -ShowPlan
```

`reset_demo.ps1` is intentionally guarded on Day 10 and does not prune Docker, delete volumes, delete unrelated projects, or touch protected source.

### Superset

Tracked reconstruction source is stored under `superset_exports/day10/`.

Required demo baseline (additional generated assets are allowed):

- 2 dashboards
- 2 datasets
- 18 charts
- 7 native filters
- 1 Trino database connection

### Service ports

| Service | Container port |
| --- | ---: |
| PostgreSQL | 5432 |
| Apache Ozone SCM | 9876 |
| Apache Ozone OM | 9874 |
| Apache Ozone S3 Gateway | 9878 |
| Apache Ozone Recon | 9888 |
| Nessie | 19120 |
| Airflow Webserver | 8080 |
| Trino | 8080 |
| Superset | 8088 |

Published host ports remain defined by the Compose files.

### Known limitations

- Day 10 validates reproducibility on the existing development machine.
- A genuinely empty clean-clone environment is validated on Day 11.
- Destructive in-place reset is intentionally not automated on Day 10.
- Production monitoring, production secret management, OAuth/mTLS, and unrelated architecture changes are outside this scope.

### Runtime-state rule

**Do not copy Docker volumes or runtime state between machines.**

Do not copy `postgres_data`, Ozone service volumes, `superset_home`, Ozone objects, Nessie history, Airflow metadata, or existing Iceberg state.

**CLEAN-MACHINE ACCEPTANCE = DAY 11**

<!-- DAY10_TEAM_REPRO_END -->
