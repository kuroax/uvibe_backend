# Uvibe Backend

YouTube is Uvibe’s only media provider. The intended flow is offline YouTube video identification, authorized acquisition, private quarantine, isolated multimedia processing, and delivery of a verified MP3 or MP4. The backend identifies YouTube URLs offline, accepts operator-approved local imports into private quarantine, and processes generated local fixtures. Automated provider acquisition and acquired-media execution remain disabled. The frontend has its own repository and lifecycle.

The next development path starts with a video exported by its owner through YouTube Studio. See the [YouTube source contract and import decision](docs/adr/0008-youtube-source-and-owned-import.md).

## Requirements

- Standard CPython 3.14.10 and uv 0.13.10. [Install uv](https://docs.astral.sh/uv/getting-started/installation/).
- Docker Engine with Compose and Buildx. Local verification uses Apple silicon macOS and Linux ARM64 containers. The lockfile also covers glibc Linux on x86-64. [Docker Desktop for Apple silicon](https://docs.docker.com/desktop/setup/install/mac-install/).

## Start the local runtimes

Create a private `.env` from `.env.example`. Set a different random password for each blank variable, for example using `openssl rand -hex 24`. With an existing `.env`, keep its PostgreSQL bootstrap password and add the four new role passwords. Set `UVIBE_TRUSTED_JOBS=true` and `UVIBE_ENVIRONMENT=local` to enable the local workload.

```sh
docker compose config --quiet
docker buildx build --load --tag uvibe-api:latest .
docker buildx build --load --target worker --tag uvibe-worker:latest .
docker buildx build --load --target executor --tag uvibe-media-executor:latest .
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
  --data '{"operation":"extract-mp3","fixture":"av-mp4"}'
curl --fail http://127.0.0.1:8000/conversions/JOB_ID
curl --fail http://127.0.0.1:8000/conversions/JOB_ID/result
curl --fail -X POST http://127.0.0.1:8000/conversions/JOB_ID/cancel
```

Submission returns `202` and a `Location` header. Reuse the same idempotency key and payload to retrieve the same job. Reusing that key with different parameters returns `409`. Unknown jobs return `404`. Result retrieval returns `409` before publication, `200` while available, and `410` after expiration. A successful conversion retains its `succeeded` state after expiry and drops its result link. Database or committed artifact errors return `503`. Temporary storage admission failures return `503` with `Retry-After`. The request body limit is 1 KiB. The existing `{"repetitions":3}` workload still accepts 1–1024 repetitions. Local Swagger is available at `/docs`.

| Operation | Fixture | Download |
| --- | --- | --- |
| `extract-mp3` | `av-mp4` | Mono 16 kHz MP3 extracted from AAC audio |
| `wav-to-mp3` | `tone-wav` | Mono 16 kHz MP3 encoded from PCM |
| `remux-mp4` | `av-mkv` | MP4 with the source H.264 and AAC streams copied |
| `transcode-mp4` | `av-mkv` | MP4 with H.264 and AAC encoded from the fixture |

`video-mp4` is a video-only fixture for verifying the unsupported-media outcome. Requests with unknown profiles or fixtures, extra arguments, paths or URLs receive `422`. An accepted job can fail with `unsupported_media` if its known fixture and profile are incompatible. Use the result URL to download the verified artifact. Artifacts are limited to 64 KiB.

For an existing stack, stop the old API, Worker and Maintenance before applying the migration and starting the newly built images. Keep the database and artifact volumes. To inspect native tool provenance in the local executor image, run

```sh
docker compose run --rm --no-deps --entrypoint /usr/bin/ffmpeg media-executor -version
docker compose run --rm --no-deps --entrypoint /usr/bin/ffprobe media-executor -version
```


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
| `UVIBE_EXECUTION_SECONDS` | `15` | One wall deadline for media probing, conversion and verification |

API readiness checks the database and queue schema. Liveness reports whether the API can serve HTTP. Compose probes the worker and coordinator without HTTP servers. Logs include the request, job, generation, and outcome. Use `docker compose logs worker media-executor maintenance` to inspect execution and recovery.

## Recovery operations

Maintenance runs in its own service. The first storage ledger audit opens admission after migration. To run a single pass, use `docker compose run --rm --no-deps maintenance /app/.venv/bin/python -m uvibe.bootstrap.maintenance once`. Check the maintenance logs for missing execution-exit receipts, storage integrity incidents, delayed deletion and accounting discrepancies. A failed or missing heartbeat alone cannot confirm that processing exited. Preserve unidentified files for investigation and restore a verified object or the matching database and volume state when resolving lost references.

For a crashed worker, match the `boundary_id` in its `worker_started` event to the exact container and execution. Inspect it from the Docker host and confirm that execution exited and its private PID namespace is gone, before restarting or reusing the container. Then record the verified boundary:

```sh
docker compose run --rm --no-deps maintenance /app/.venv/bin/python \
  -m uvibe.bootstrap.maintenance record-exit --verified-boundary BOUNDARY_UUID
```

If the worker has an unconfirmed media execution or died during processing, also confirm that the corresponding executor stopped and its private PID namespace is gone. A socket error or stale socket path cannot confirm exit. For a conservative recovery window, stop both services, verify their exit with Docker, then record the worker boundary. Restart with `docker compose up --no-build -d --wait worker`, which starts its executor dependency. If the execution cannot be traced and verified, preserve its files and reservation. Keep queue rows for history and use the business recovery path for replacements. Avoid upstream same-dispatch retries and queue rewrites. Use `docker compose --profile processing stop` to stop local services while preserving database and artifact volumes.

Artifacts already committed when lifecycle support is installed keep their availability. They still consume capacity. A database owner can schedule an explicitly selected legacy artifact after reviewing the retention decision. Set `expires_at` and `delete_check_at` to the same future timestamp for the selected row, with an `expires_at IS NULL` guard. Maintenance handles subsequent safety checks and deletion.

## Private YouTube owned-media import

The Linux operator command `python -m uvibe.bootstrap.owned_import` registers an approved local handoff, streams the reviewed file into quarantine, and resolves or revokes the resulting reference. It requires the separately provisioned database role and private filesystem roots described in the operator procedure. The normal Compose services have no quarantine mount or ledger credentials. [Owner verification procedure](docs/security/youtube-acquisition.md#manual-owner-verification).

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
docker buildx build --load --target worker --tag uvibe-multimedia-check:local .
docker buildx build --load --target executor --tag uvibe-executor-check:local .
docker buildx build --load --target verification --tag uvibe-durable-tests:local .
docker buildx build --load --target fetch --tag uvibe-fetch-check:local .
docker buildx build --load --target yt-dlp-evaluation --tag uvibe-yt-dlp-evaluation:local .
UVIBE_CONTAINER_TESTS=1 uv run --locked pytest -s tests/integration/test_durable_containers.py
sh docker/verify-acquisition.sh
sh docker/verify-quarantine.sh
sh docker/verify-fetch.sh
sh docker/verify-fetch.sh --yt-dlp
```

Review the [runtime security procedure and disposition register](docs/security/README.md) when changing image pins, platform, native packages, or the Python lockfile. The [multimedia execution policy](docs/security/multimedia-threat-model.md) defines the admitted fixture source and the conditions for any future input class.

The acquisition checks use the locally built verification image, Docker Linux isolated bridge networking, and a private loopback namespace for TLS. Certificates and partial responses live on disposable tmpfs. The checks use synthetic DNS and make no Internet requests. The quarantine suite adds a disposable PostgreSQL database on a private Unix socket. It exercises scoped test grants over local TLS, the private import command with synthetic operator evidence, and crash recovery for both paths. [Acquisition transport ADR](docs/adr/0005-secure-acquisition-transport.md), [Quarantine lifecycle](docs/architecture.md#scoped-acquisition-and-private-quarantine).

The Fetch integration requires host Python 3.10 or later and Docker Linux with private cgroup v2 and isolated IPv4 and IPv6 bridge gateway modes. The verification image supplies the pinned authoritative DNS binary and tests. The Fetch image serves one transfer per fresh container and also supplies the trusted numeric TCP dialer entry point. The harness starts disposable PostgreSQL, DNS and TLS services and tests the live egress boundary. The host-side deadline starts before either execution container and verifies both exits by Docker ID before remote capacity is released. The harness removes its own containers, network and volumes on exit. The standard Compose services keep acquisition disabled. [Fetch Runtime ADR](docs/adr/0006-isolated-fetch-runtime.md).

The `yt-dlp-evaluation` target adds the pinned PyPI wheel for a test-only extractor. Use `--yt-dlp` to exercise synthetic extraction, redirect authorization, sealing and deadline enforcement for synchronous stalls. The image contains no JavaScript runtime or EJS package. Run the Fetch suites serially because they share fixed synthetic subnets. [yt-dlp evaluation ADR](docs/adr/0007-yt-dlp-extraction-evaluation.md).

The container suite creates and tears down a uniquely named project, credentials, and volumes. Run it against a local Docker daemon. The verification image contains tests and development dependencies. The default runtime serves API and Maintenance. The worker target includes generated local fixtures and opens them from a read-only filesystem. The executor target contains the signed native packages and a standard-library Python entry point. Executor startup requires the Compose network, PID, filesystem and privilege settings, a private cgroup v2 with the declared resource bounds, and bounded scratch and IPC tmpfs mounts. The executor recreates the listener at startup. [Architecture](docs/architecture.md), [Durable processing ADR](docs/adr/0001-durable-processing.md), [Artifact storage ADR](docs/adr/0002-local-artifact-lifecycle.md), [Native multimedia ADR](docs/adr/0003-native-multimedia.md), [Isolated execution ADR](docs/adr/0004-isolated-media-execution.md), [Repository instructions](AGENTS.md).
