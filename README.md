# Uvibe Backend

YouTube is Uvibe’s only media provider. The intended flow is offline YouTube video identification, authorized acquisition, private quarantine, isolated multimedia processing, and delivery of a verified MP3 or MP4. The backend identifies YouTube URLs offline, accepts operator-approved local imports into private quarantine, and processes generated local fixtures. A separate local Compose overlay enables reviewed YouTube acquisition through quarantine only. The frontend has its own repository and lifecycle.

The private import regression tests use synthetic operator evidence. A real YouTube Studio export still requires an approved verification. [YouTube source contract and import decision](docs/adr/0008-youtube-source-and-owned-import.md).

## Requirements

- Standard CPython 3.14.10 and uv 0.13.10. [Install uv](https://docs.astral.sh/uv/getting-started/installation/).
- Docker Engine with Compose and Buildx. Local verification uses Apple silicon macOS and Linux ARM64 containers. The lockfile also covers glibc Linux on x86-64. [Docker Desktop for Apple silicon](https://docs.docker.com/desktop/setup/install/mac-install/).

## Start the local runtimes

Create a private `.env` from `.env.example`. Generate a distinct random password for each login with `openssl rand -hex 24`. When reusing an existing database volume, keep its PostgreSQL bootstrap password and supply any missing role passwords. Set `UVIBE_TRUSTED_JOBS=true` and `UVIBE_ENVIRONMENT=local` to enable the local workload.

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

`video-mp4` is a video-only fixture for verifying the unsupported-media outcome. Requests with unknown profiles or fixtures, extra arguments, or invalid source URLs receive `422`. A valid YouTube URL submitted with `extract-mp3` receives `503 YouTube acquisition unavailable` before job admission. An accepted job can fail with `unsupported_media` if its known fixture and profile are incompatible. Use the result URL to download the verified artifact. Artifacts are limited to 64 KiB.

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
| `UVIBE_RETENTION_SECONDS` | `3600` | Grace period before closed conversion-attempt staging and unpublished output can be cleaned, subject to verified exit |
| `UVIBE_ARTIFACT_AVAILABILITY_SECONDS` | `86400` | Availability of newly published results, from 1 second to 365 days. This is a development policy. |
| `UVIBE_MAX_ATTEMPTS` | `3` | Initial attempt plus replacements, persisted on submission |
| `UVIBE_MAX_RESERVED_ATTEMPTS` | `128` | Shared admission ceiling. Keep the same value across the submitter and coordinator. |
| `UVIBE_MAX_RESERVED_BYTES` | `16777216` | Shared logical byte budget. Keep the same value across the submitter and coordinator. |
| `UVIBE_STORAGE_HEADROOM_BYTES` | `67108864` | Filesystem free-space margin for admission and processing. Keep the same value across the runtimes. |
| `UVIBE_LEASE_SECONDS` | `20` | Business running lease |
| `UVIBE_EXECUTION_SECONDS` | `15` | One wall deadline for media probing, conversion and verification |

Private quarantine uses [separate retention settings](docs/architecture.md#scoped-acquisition-and-private-quarantine) for sealed inputs and stopped partial acquisitions.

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

The controlled local YouTube overlay uses `-f compose.yaml -f compose.youtube.yaml` and runs the producer as a Unix socket service. Set `UVIBE_YOUTUBE_ACQUISITION_ONLY=true` on that overlay to keep a verified input in quarantine and end the conversion with `unsupported_media` before media execution. Controlled admission still requires a reviewed synthetic grant. [Acquisition lifecycle](docs/architecture.md#scoped-acquisition-and-private-quarantine).

### Reviewed YouTube acquisition

With Docker, Compose, Buildx, Make, and `python3` available, supply the database passwords from `.env.example` in your private `.env`. Keep the existing passwords when reusing a database. Supply `UVIBE_YOUTUBE_PRINCIPAL` as a UUID through `.env` or the shell and leave `UVIBE_YOUTUBE_CONTROLLED` false. Run `make dev` to build missing live images, provision an uninitialized database, apply migrations, and wait for the API and processing services to become healthy. The API health check calls `/health/ready`.

`make stop` stops the `uvibe-youtube-live` project and preserves its volumes. Both commands use the same Compose configuration and image overrides. `make dev` reuses existing tags. After changing build inputs, select fresh tags through the image overrides or rebuild the configured tags.

For an acquisition, use an approved individual, non-live video. The live overlay enforces acquisition-only mode with limits of four seconds and 64 KiB of WebM/Opus audio. Set `UVIBE_YOUTUBE_PRINCIPAL` to the reviewed principal UUID. `youtube-authorize` writes the grant to PostgreSQL and prints its acquisition UUID. Register immediately before submitting because the grant expires after ten minutes. Take `VIDEO_ID`, `REVIEW_UUID`, and `APPROVED_URL` from the same review. Supply one to four exact reviewed CDN hosts or, if the review explicitly permits per-attempt discovery, pass `--discover-cdn` as the sole destination argument. Discovery uses the reviewed video's player metadata and requires a directly signed, eligible WebM/Opus URL. [Access and content review](docs/security/youtube-acquisition.md#provider-access-and-content-rights).

```sh
compose_live() {
  docker compose --project-name uvibe-youtube-live \
    -f compose.yaml -f compose.youtube.yaml -f compose.youtube-live.yaml --profile processing "$@"
}
compose_live run --rm --no-deps youtube-authorize \
  "$VIDEO_ID" "$REVIEW_UUID" "${REVIEWED_CDN_HOSTS[@]}"
# For a review that explicitly approves discovery, use this registration form instead.
# compose_live run --rm --no-deps youtube-authorize "$VIDEO_ID" "$REVIEW_UUID" --discover-cdn
curl --fail-with-body -i "http://127.0.0.1:${UVIBE_HTTP_PORT:-8000}/conversions" \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $REVIEW_UUID" \
  --data "{\"operation\":\"extract-mp3\",\"url\":\"$APPROVED_URL\"}"
```

Use the returned job ID to inspect the corresponding `uvibe.acquisitions` row by joining `uvibe.jobs.acquisition_id` to `uvibe.acquisitions.id`. Verify `state = 'sealed'`, `source_id`, `received_bytes`, `sha256`, and `fetch_exited_at <= finished_at`. A discovery seal also records the SHA-256 of the exact authorized resource URL in `resource_sha256`. The protected file is `/quarantine/inputs/<object_id without hyphens>/input` in the Worker. Verify its length and digest there. A successfully sealed acquisition produces `unsupported_media` on the conversion and no result artifact. For a failed acquisition, inspect `uvibe.acquisitions.failure` and the `youtube-egress` service log.

### Policy-based YouTube conversion

The URL-to-MP3 composition is for a single trusted local principal. Enable it after the owner approves direct, credential-free yt-dlp access to the submitted video's watch page, the YouTube player endpoint and its directly signed media URLs, and confirms the permitted source scope and processing rights. Keep production activation pending until those approvals, the production media limits and the runtime capacity are established. [Access and content review](docs/security/youtube-acquisition.md#provider-access-and-content-rights).

Use the private `.env` passwords described above. Run these commands from the backend checkout. Use fresh image tags for changed builds and keep the conversion project separate from the reviewed acquisition pilot. If both projects run, give them different HTTP ports.

```sh
export UVIBE_YOUTUBE_ACQUISITION_POLICY=direct-player-webm
export UVIBE_YOUTUBE_PRINCIPAL=YOUR_LOCAL_PRINCIPAL_UUID
export UVIBE_YOUTUBE_CONTROLLED=false
export UVIBE_HTTP_PORT=8000
export UVIBE_IMAGE=uvibe-youtube-live-api:youtube-convert-v1
export UVIBE_WORKER_IMAGE=uvibe-youtube-live-worker:youtube-convert-v1
export UVIBE_EXECUTOR_IMAGE=uvibe-youtube-live-executor:youtube-convert-v1
export UVIBE_YOUTUBE_LIVE_PRODUCER_IMAGE=uvibe-youtube-live-producer:youtube-convert-v1
export UVIBE_YOUTUBE_EGRESS_IMAGE=uvibe-youtube-egress:youtube-convert-v1

compose_convert() {
  docker compose --project-name uvibe-youtube-convert \
    -f compose.yaml -f compose.youtube.yaml -f compose.youtube-live.yaml \
    -f compose.youtube-convert.yaml --profile processing "$@"
}
compose_convert config --quiet
compose_convert build api worker media-executor youtube-producer youtube-egress
compose_convert up --no-build -d --wait db
compose_convert run --rm --no-deps provision \
  /app/.venv/bin/python -m uvibe.bootstrap.migrate provision --if-uninitialized
compose_convert run --rm --no-deps migrate
compose_convert up --no-build -d --wait api worker maintenance
```

The local profile accepts individual HTTPS watch, short-link and Shorts URLs. It selects one directly signed WebM/Opus audio stream with a declared size up to 2.5 MiB (2,621,440 bytes) and duration up to 285 seconds. The executor accepts one 48 kHz mono or stereo Opus stream and produces mono 16 kHz, 32 kb/s MP3 up to 1.125 MiB. The acquisition ledger allows 8 MiB total including any unsettled reservations and retained seals. A new maximum-size attempt reserves 7.5 MiB before download and can start only if the ledger has room for that reservation. The producer has a 180-second child wall timeout and 4 CPU seconds. The yt-dlp socket timeout is 12 seconds. The egress session allows 190 seconds for proxy startup, acquisition, and teardown. The Worker allows 192 seconds for acquisition setup, verified exit, and handoff validation within the 195-second database attempt window. The Worker renews the conversion lease while it waits for the acquisition. Producer and egress timings share the attempt boundary ID. Egress reports the timestamps and byte counts for the first and last forwarded media chunks, including interrupted bodies. The executor uses the 15-second default processing budget for inspection, conversion, and output validation. The acquisition authority expires after ten minutes. The 285-second local ceiling comes from the existing extended executor budget. Establish supported production duration, format coverage, output quality, concurrency, and storage capacity before deploying this policy.

After approval, set `VIDEO_ID_1` and `VIDEO_ID_2` to the two distinct real non-music video IDs selected for the run. Use `jq`, `ffmpeg`, and the following commands to capture each submission, terminal job status, download response, and full decode. Keep the resulting directory as the verification evidence for the run.

```sh
set -eu
: "${VIDEO_ID_1:?Set the first approved real video ID}"
: "${VIDEO_ID_2:?Set the second approved real video ID}"
test "$VIDEO_ID_1" != "$VIDEO_ID_2"
evidence=$(mktemp -d)
base="http://127.0.0.1:${UVIBE_HTTP_PORT:-8000}"
for video in "$VIDEO_ID_1" "$VIDEO_ID_2"; do
  printf '%s\n' "$video" | LC_ALL=C grep -Eq '^[A-Za-z0-9_-]{11}$'
  request=$(jq -nc --arg url "https://www.youtube.com/watch?v=$video" \
    '{operation:"extract-mp3",url:$url}')
  code=$(curl -sS --max-time 10 -D "$evidence/$video.submit.headers" \
    -o "$evidence/$video.submit.json" -w '%{http_code}' \
    -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuidgen)" \
    --data "$request" "$base/conversions")
  test "$code" = 202
  id=$(jq -er '.id' "$evidence/$video.submit.json")
  for attempt in $(seq 1 90); do
    curl -fsS --max-time 5 "$base/conversions/$id" > "$evidence/$video.job.json"
    case $(jq -er '.state' "$evidence/$video.job.json") in
      succeeded) break ;;
      failed|cancelled) cat "$evidence/$video.job.json" >&2; exit 1 ;;
    esac
    sleep 1
  done
  result=$(jq -er 'select(.state == "succeeded") | .result_url' "$evidence/$video.job.json")
  response=$(curl -sS --max-time 35 -D "$evidence/$video.download.headers" \
    -o "$evidence/$video.mp3" -w '%{http_code} %{content_type}' "$base$result")
  test "$response" = '200 audio/mpeg'
  ffmpeg -v error -xerror -err_detect explode -i "$evidence/$video.mp3" \
    -map 0:a:0 -f null - > "$evidence/$video.decode.log" 2>&1
  printf '%s\n' 'Full audio decode passed' >> "$evidence/$video.decode.log"
done
printf 'Verification evidence in %s\n' "$evidence"
```

For an existing conversion project, stop API admission, stop the processing services, run `compose_convert run --rm --no-deps --pull never migrate` with the updated API image, and recreate the processing services and API together using the updated images and Compose files. Keep PostgreSQL and the volumes for queued jobs, protected inputs and published results. Migration 015 preserves existing grants at their issued byte limit and replays still resolve to the original jobs. Existing jobs keep their original authorization expiry.

To restore the previous conversion release, stop API admission and wait for queued, running and retryable jobs with the 2.5 MiB grant to reach a terminal state while the updated Worker and Maintenance services are running. Stop processing and restore the previous Compose overlay and image tags, then recreate the services in the same project. Keep migration 015 and the existing volumes. The previous API can issue 1.25 MiB grants against the widened schema, and terminal jobs and their result URLs remain available subject to the existing retention policy.

## Verify changes

```sh
uv python install
uv lock --check
uv sync --locked
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy src tests/fixtures/yt_dlp_evaluation.py
PYTHONPATH=. uv run --locked lint-imports
uv run --locked pytest
uv build
uv audit --locked
docker buildx build --load --tag uvibe-durable-check:local .
docker buildx build --load --target worker --tag uvibe-multimedia-check:local .
docker buildx build --load --target executor --tag uvibe-executor-check:local .
docker buildx build --load --target verification --tag uvibe-durable-tests:local .
docker buildx build --load --target youtube-local-verification --tag uvibe-youtube-verification:local .
docker buildx build --load --target youtube-pilot-egress --tag uvibe-youtube-egress:local .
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

The Fetch integration requires host Python 3.10 or later and Docker Linux with private cgroup v2 and isolated IPv4 and IPv6 bridge gateway modes. It uses the verification and Fetch images built above and creates disposable PostgreSQL, DNS and TLS services. The harness checks egress, deadline enforcement and verified exit before capacity release, then removes its own resources. [Fetch Runtime ADR](docs/adr/0006-isolated-fetch-runtime.md).

The `yt-dlp-evaluation` target adds the pinned PyPI wheel for a test-only extractor. Use `--yt-dlp` to exercise synthetic extraction, redirect authorization, sealing and deadline enforcement for synchronous stalls. The image contains no JavaScript runtime or EJS package. Run the Fetch suites serially because they share fixed synthetic subnets. [yt-dlp evaluation ADR](docs/adr/0007-yt-dlp-extraction-evaluation.md).

Run the container suite against a local Docker daemon. It creates and tears down a uniquely named project, credentials and volumes. Executor startup requires the Compose isolation settings, private cgroup v2 with the declared resource bounds, and bounded scratch and IPC tmpfs mounts. [Architecture](docs/architecture.md), [Isolated execution ADR](docs/adr/0004-isolated-media-execution.md), [Repository instructions](AGENTS.md).

Run the controlled URL-to-MP3 integration with the API, executor, and verification images built above.

```sh
UVIBE_CONTAINER_TESTS=1 uv run --locked pytest -s tests/integration/test_durable_containers.py::test_controlled_youtube_url_to_mp3
```

The test uses a loopback converter with a generated 285-second MP3 at 192 kbps. It verifies the same durable job through download and covers provider failure, invalid media, digest mismatch, an off-origin download path, oversize streaming, deadline, and cancellation.

### Controlled YouTube source handoff

Build the API, Media Executor and verification images above. Run the controlled handoffs in disposable Docker/PostgreSQL projects.

```sh
UVIBE_CONTAINER_TESTS=1 uv run --locked pytest -s \
  tests/integration/test_durable_containers.py::test_controlled_youtube_conversion
```

The `owned-import` case uses a local file and synthetic review. The `network-handoff` case generates WebM/Opus locally and passes it through the source-only sealer and durable Worker handoff for a synthetic video ID. It checks acquisition-only sealing, rejected limits, mismatched receipts, corrupted bytes, repeated dispatch, cancellation and reservation retention when producer exit cannot be confirmed. The `network-handoff-285s` case verifies a fully decodable 285-second MP3 under the existing extended synthetic profile and confirms that an independently probed over-duration source publishes no artifact. All cases check that the standard API rejects the YouTube URL before creating a job.
