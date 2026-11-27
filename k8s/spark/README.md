# Spark runtime on Docker Desktop Kubernetes

Airflow runs in Docker Compose and submits every PySpark workload to the
Spark Operator in the `lakehouse-spark` namespace. Apache Ozone is the only
object store; Spark pods reach its S3 Gateway through
`http://host.docker.internal:9878`.

## Build and publish the runtime image

Build the Airflow image first because it supplies the pinned Iceberg, Nessie,
and S3A JARs used by `spark.Dockerfile`:

```powershell
docker compose build airflow-webserver
$apiSparkImage = "your-registry.example/lakehouse-spark:api-models"
docker build -f spark.Dockerfile -t $apiSparkImage .
docker push $apiSparkImage
```

## Deploy API models

- Set `API_SPARK_IMAGE` to the image just published. Rebuild the backend and
  frontend and recreate both Airflow services with the updated Compose file.
  Enable the `universal_lakehouse_pipeline` DAG if it was paused on the server.
- Set `API_MODELS_DIR` to the directory containing your versioned model YAML
  and its referenced JSON Schema files. Compose mounts the directory read-only.
  Populate the Spark driver mount with the same files:

  ```bash
  kubectl -n lakehouse-spark create configmap lakehouse-api-models \
    --from-file="$API_MODELS_DIR" --dry-run=client -o yaml | kubectl apply -f -
  ```

- A deployment without models can use the empty default directory and omit the
  ConfigMap. Such sources can be saved and synced via Airflow directly to
  Bronze. To run the education demo, explicitly set `API_MODELS_DIR` to
  `./lakehouse/spark/contracts/demo`.
- For a model with Silver or Gold, deploy its Silver processor and register its
  dataset in the GX registries mounted from `API_GX_CONFIG_DIR`. Set
  `gx_contract_version` to the GX route version to use for that dataset.
  For Gold, supply the declared selector, output aliases and models/tests in
  the dbt project mounted from `API_DBT_PROJECT_DIR` and start the dbt worker
  with `docker-compose.dbt.yml`. Treat each
  published model version as immutable and add a version for changes.

## Create runtime secrets

Create secrets directly from `.env`; never export or commit their manifests:

```powershell
$s3AccessKey = (Get-Content .env | Where-Object { $_ -match '^S3_ACCESS_KEY=' } | Select-Object -First 1) -replace '^S3_ACCESS_KEY=', ''
$s3SecretKey = (Get-Content .env | Where-Object { $_ -match '^S3_SECRET_KEY=' } | Select-Object -First 1) -replace '^S3_SECRET_KEY=', ''
$postgresPassword = (Get-Content .env | Where-Object { $_ -match '^PG_PASSWORD=' } | Select-Object -First 1) -replace '^PG_PASSWORD=', ''

kubectl create namespace lakehouse-spark --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic ozone-s3-credentials `
  --namespace lakehouse-spark `
  --from-literal=access-key=$s3AccessKey `
  --from-literal=secret-key=$s3SecretKey `
  --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic postgres-credentials `
  --namespace lakehouse-spark `
  --from-literal=password=$postgresPassword `
  --dry-run=client -o yaml | kubectl apply -f -

Remove-Variable s3AccessKey, s3SecretKey, postgresPassword
```

For a private Docker Hub repository, attach a registry secret to the
`spark-operator-spark` service account.

## Configure Airflow access

```powershell
kubectl apply -f k8s/spark/airflow-rbac.yaml

$apiServer = (kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}').Replace('127.0.0.1', 'host.docker.internal')
$airflowToken = kubectl create token airflow-spark-submitter `
  --namespace lakehouse-spark `
  --duration=720h

$airflowToken | docker compose exec -T `
  -e KUBERNETES_API_SERVER=$apiServer `
  airflow-webserver `
  python /opt/airflow/k8s/spark/configure_airflow_connection.py

Remove-Variable airflowToken, apiServer
```

`airflow-init` creates the one-slot `spark_k8s` pool. Recreate Airflow after
changing DAGs or mounts:

```powershell
docker compose up -d --force-recreate airflow-init airflow-webserver airflow-scheduler
```

## Validate the integration

```powershell
kubectl delete sparkapplication spark-iceberg-smoke-test `
  --namespace lakehouse-spark --ignore-not-found
kubectl apply -f k8s/spark/spark-iceberg-smoke-test.yaml
kubectl get sparkapplication spark-iceberg-smoke-test `
  --namespace lakehouse-spark --watch
```

The driver log must contain:

```text
LAKEHOUSE_SMOKE_TEST_OK
TABLE=lakehouse.spark_smoke.spark_k8s_smoke
ROW_COUNT=3
```

Verify the same table through Trino:

```powershell
docker compose exec trino trino `
  --execute 'SELECT * FROM lakehouse.spark_smoke.spark_k8s_smoke ORDER BY id'
```

All templates under `k8s/spark/templates` use the v3 image, Ozone S3 Gateway,
Nessie, namespace-scoped RBAC, and the `ozone-s3-credentials` secret.
