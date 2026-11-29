# Uvibe Backend

Uvibe acquires, inspects, converts, and delivers multimedia that users own, are authorized to use, or can legally download. The current backend includes durable conversion jobs and a fixed trusted local workload. The frontend has its own repository and lifecycle.

## Requirements

- Standard CPython 3.14.10 and uv 0.13.10. [Install uv](https://docs.astral.sh/uv/getting-started/installation/).
- Docker Engine with Compose and Buildx. Local verification uses Apple silicon macOS and Linux ARM64 containers. The lockfile also covers glibc Linux on x86-64. [Docker Desktop for Apple silicon](https://docs.docker.com/desktop/setup/install/mac-install/).

## Start the local runtimes

Create a private `.env` from `.env.example`. Set a different random password for each blank variable, for example using `openssl rand -hex 24`. With an existing `.env`, keep its PostgreSQL bootstrap password and add the four new role passwords. Set `UVIBE_TRUSTED_JOBS=true` and `UVIBE_ENVIRONMENT=local` to enable the local workload.

```sh
docker compose config --quiet
docker buildx build --load --tag uvibe-api:latest .
docker compose up --no-build -d --wait db
docker compose run --rm --no-deps provision
docker compose run --rm --no-deps migrate
docker compose up --no-build -d --wait api worker maintenance
curl --fail http://127.0.0.1:8000/health/ready
```

Buildx works around Compose Bake filesystem entitlement failures without changing Docker security settings. The `provision` command creates the roles and schemas and applies the credentials from `.env`. The `migrate` command can be repeated. Use `docker compose up --no-build -d --wait api` for the API alone after setup. Compose publishes the API on loopback and PostgreSQL only joins the internal database network. Docker operators can inspect environment values. Keep credentials and artifacts local.

```sh
curl --fail-with-body -i http://127.0.0.1:8000/conversions \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: my-first-conversion' \
  --data '{"repetitions":3}'
curl --fail http://127.0.0.1:8000/conversions/JOB_ID
curl --fail http://127.0.0.1:8000/conversions/JOB_ID/result
curl --fail -X POST http://127.0.0.1:8000/conversions/JOB_ID/cancel
```

Submission returns `202` and a `Location` header. Reuse the same idempotency key and payload to retrieve the same job. Reusing that key with different parameters returns `409`. Unknown jobs return `404`. Result retrieval returns `409` before publication, `200` while available, and `410` after expiration. A successful conversion retains its `succeeded` state after expiry and drops its result link. Database or committed artifact errors return `503`. Temporary storage admission failures return `503` with `Retry-After`. Requests accept 1–1024 repetitions and a body of at most 1 KiB. Local Swagger is available at `/docs`.

Set `UVIBE_ENVIRONMENT=production` and `UVIBE_TRUSTED_JOBS=false` to verify the routes are unavailable in production mode. Keep the host binding on loopback for the unauthenticated local interface.

| Configuration | Default | Meaning |
| --- | --- | --- |
| `UVIBE_ENVIRONMENT` | `production` in Python, `local` in Compose | Local mode enables Swagger and permits explicit trusted-workload enablement |
| `UVIBE_TRUSTED_JOBS` | `false` | Mounts the local conversion routes and enables Worker and Maintenance |
| `UVIBE_LOG_LEVEL` | `INFO` | Structured application log level |
| `UVIBE_HTTP_PORT` | `8000` | Compose loopback port |
| `UVIBE_DATABASE_PASSWORD` | Required for database-backed operation | Compose maps each runtime's individual password to this setting |
| `UVIBE_RETENTION_SECONDS` | `3600` | Grace period before closed attempt staging and private objects can be cleaned, subject to verified exit |
| `UVIBE_ARTIFACT_AVAILABILITY_SECONDS` | `86400` | Availability of newly published results, from 1 second to 365 days. This is a development policy. |
| `UVIBE_MAX_ATTEMPTS` | `3` | Initial attempt plus replacements, persisted on submission |
| `UVIBE_MAX_RESERVED_ATTEMPTS` | `128` | Shared admission ceiling. Keep the same value across the submitter and coordinator. |
| `UVIBE_MAX_RESERVED_BYTES` | `16777216` | Shared logical byte budget. Keep the same value across the submitter and coordinator. |
| `UVIBE_STORAGE_HEADROOM_BYTES` | `67108864` | Filesystem free-space margin for admission and processing. Keep the same value across the runtimes. |
| `UVIBE_LEASE_SECONDS` | `20` | Business running lease |
| `UVIBE_EXECUTION_SECONDS` | `15` | Worker processing deadline |

API readiness checks the database and queue schema. Liveness reports whether the API can serve HTTP. Compose probes the worker and coordinator without HTTP servers. Logs include the request, job, generation, and outcome. Use `docker compose logs worker maintenance` to inspect execution and recovery.

## Recovery operations

Maintenance runs in its own service. The first storage ledger audit opens admission after migration. To run a single pass, use `docker compose run --rm --no-deps maintenance /app/.venv/bin/python -m uvibe.bootstrap.maintenance once`. Check the maintenance logs for missing execution-exit receipts, storage integrity incidents, delayed deletion and accounting discrepancies. A failed or missing heartbeat alone cannot confirm that processing exited. Preserve unidentified files for investigation and restore a verified object or the matching database and volume state when resolving lost references.

For a crashed worker, match the `boundary_id` in its `worker_started` event to the exact container and execution. Inspect it from the Docker host and confirm that execution exited and its private PID namespace is gone, before restarting or reusing the container. Then record the verified boundary:

```sh
docker compose run --rm --no-deps maintenance /app/.venv/bin/python \
  -m uvibe.bootstrap.maintenance record-exit --verified-boundary BOUNDARY_UUID
```

If the execution cannot be traced and verified, preserve its files. Keep queue rows for history and use the business recovery path for replacements. Avoid upstream same-dispatch retries and queue rewrites. Use `docker compose --profile processing stop` to stop local services while preserving database and artifact volumes.

Artifacts already committed when lifecycle support is installed keep their availability. They still consume capacity. A database owner can schedule an explicitly selected legacy artifact after reviewing the retention decision. Set `expires_at` and `delete_check_at` to the same future timestamp for the selected row, with an `expires_at IS NULL` guard. Maintenance handles subsequent safety checks and deletion.

## Verify changes

```sh
uv python install
uv lock --check
uv sync --locked
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy src
uv run --locked lint-imports
uv run --locked pytest
uv build
uv audit --locked
docker buildx build --load --tag uvibe-durable-check:local .
docker buildx build --load --target verification --tag uvibe-durable-tests:local .
UVIBE_CONTAINER_TESTS=1 uv run --locked pytest -s tests/integration/test_durable_containers.py
```

The container suite creates and tears down a uniquely named project, credentials, and volumes. Run it against a local Docker daemon. The verification image contains tests and development dependencies. The final runtime target contains the installed application and production dependencies. [Architecture](docs/architecture.md), [Durable processing ADR](docs/adr/0001-durable-processing.md), [Artifact storage ADR](docs/adr/0002-local-artifact-lifecycle.md), [Repository instructions](AGENTS.md).
