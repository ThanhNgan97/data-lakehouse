# University Mock API

The service reads from an existing PostgreSQL database using a read-only transaction. Give it a database login with SELECT access to the test table. The image contains the API and dependencies. Database setup and cleanup happen separately.

Set `UNI_MOCK_DATABASE_URL` in the shell or the root Compose `.env`. For PostgreSQL on the same Compose network, use a URL such as `postgresql://mock_reader:PASSWORD@postgres:5432/uni_mock_db`. For PostgreSQL running on the Windows host with Docker Desktop, use `host.docker.internal` as the hostname.

The endpoint reads `public.students` by default. Override `UNI_MOCK_SCHEMA`, `UNI_MOCK_STUDENTS_TABLE` and `UNI_MOCK_STUDENT_KEY` to match your schema. The key defaults to `id` and must be an indexed, unique, non-null integer column. Use a view to expose only the columns needed by the lakehouse if the table contains other data.

Run from the repository root.

```powershell
docker compose -p newdirection -f docker-compose.yml -f docker-compose.mock-api.yml up -d --build uni-mock-api
Invoke-RestMethod 'http://localhost:8091/api/v1/students?limit=2'
```

In the lakehouse API source, set the URL to `http://uni-mock-api:8000/api/v1/students` when the worker shares the Compose network. Set `pagination_mode` to `cursor` and `records_path` to `data`. Send the returned `pagination.next_cursor` verbatim as the next request's `cursor`. The final page returns `has_more: false` and `next_cursor: null`. OpenAPI docs are available at `http://localhost:8091/docs`.
