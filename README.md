# Uvibe Backend

Uvibe is an independent backend for acquiring, inspecting, processing, converting, and delivering multimedia that the user owns, is authorized to use, or can legally download. The current foundation provides API health checks, environment configuration, logging, and a repeatable engineering workflow. The frontend has its own repository and lifecycle.

## Requirements

- CPython 3.14.10 and uv 0.13.10. [Install uv](https://docs.astral.sh/uv/getting-started/installation/).
- The supported development host is Apple silicon macOS. The lockfile also covers glibc Linux on x86-64 and ARM64.
- Docker Engine with a current Docker Compose plugin for the container workflow. On macOS, install and start [Docker Desktop for Apple silicon](https://docs.docker.com/desktop/setup/install/mac-install/).

## Local API

```sh
uv python install
uv sync --locked
UVIBE_ENVIRONMENT=local uv run --locked uvicorn uvibe.bootstrap.api:create_app \
  --factory --lifespan on --no-access-log --no-proxy-headers
```

Uvicorn listens on `127.0.0.1:8000` by default. `GET /health/live` returns `200` and `{"status":"live"}` when the process can serve HTTP. `GET /health/ready` returns `200` and `{"status":"ready"}` during the active application lifespan and `503` otherwise. The probes require only the API process. Local mode exposes Swagger UI at `/docs` and its schema at `/openapi.json`.

| Variable | Default | Accepted values and effect |
| --- | --- | --- |
| `UVIBE_ENVIRONMENT` | `production` | `local`, `test`, `production`. Swagger UI and OpenAPI are exposed only in `local`. |
| `UVIBE_LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`. Applies to the application namespace. |

Set these in the process environment or supply a validated `Settings` instance in tests. The application rejects invalid values at startup. Production uses the same typed settings with documentation disabled and has no required application secrets at this stage. The application emits JSON lifecycle events to stderr. Uvicorn server diagnostics use its standard logger. The supported launch commands disable request access logs and forwarded-header handling.

## Verify changes

```sh
uv lock --check
uv sync --locked
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy src
uv run --locked lint-imports
uv run --locked pytest
uv run --locked pytest --cov --cov-report=term-missing
uv build
uv audit --locked
```

Regenerate `uv.lock` with `uv lock` when changing dependencies. Review the diff and synchronize with `uv sync --locked`. A production-only environment uses `uv sync --locked --no-dev --no-editable --no-build`. Tests run without external services. The dependency audit covers Python packages and requires network access to the advisory service.

## Local containers

Run these commands on a new checkout. Add the generated PostgreSQL password to `.env` before starting Compose. Keep that password for the lifetime of the development volume.

```sh
cp -n .env.example .env
# On first setup, put this command's output in POSTGRES_PASSWORD in .env.
openssl rand -hex 24
docker compose config --quiet
docker compose up --build --wait
curl --fail http://127.0.0.1:8000/health/ready
docker compose exec db psql -U uvibe -d uvibe -c 'SELECT 1;'
docker compose down
```

Compose uses `.env` for interpolation and passes the relevant variables to each service. PostgreSQL requires `POSTGRES_PASSWORD` and initializes the `uvibe` user and database on a fresh volume. Its credentials persist with the volume. PostgreSQL stays on an internal Docker network with no published host port. The API uses a loopback host port and runs independently of the database. `docker compose down` preserves database data.

## Repository layout

- `src/uvibe/bootstrap` owns API composition and operational endpoints.
- `src/uvibe/config.py` defines typed runtime settings.
- `src/uvibe/infrastructure/observability` configures application logging.
- `tests` contains settings, API, and installed-package checks.
- `docs` describes the architecture and future feature boundaries.
- `.github/workflows/ci.yml` verifies the Python project and package on GitHub Actions.

The API and local infrastructure are in place. Multimedia operations, database access from the application, migrations, workers, durable jobs, and authenticated artifact delivery are future work. See [the architecture](docs/architecture.md) and [repository instructions](AGENTS.md).
