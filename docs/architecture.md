# Uvibe backend architecture

Uvibe follows a feature-first modular monolith with pragmatic Clean Architecture and a planned durable job execution model. The backend has one application and one set of business rules. Its API and future worker can be deployed as separate processes from the same backend package. The frontend evolves and deploys from a separate repository.

## Implemented foundation

`uvibe.bootstrap.api` is the API composition root. It loads `uvibe.config.Settings`, configures the standard-library JSON logger in `uvibe.infrastructure.observability`, and binds the operational HTTP routes. The lifespan marks the process ready after initialization and clears readiness at shutdown. Readiness covers this lifecycle because the implemented endpoints need no external services.

The `uvibe` distribution uses the `src` layout and Astral's `uv_build` backend, which supports building an ordinary Python package without adding a runtime dependency. The CPython patch, uv version, and container image digests are pinned. Production and development dependency groups resolve through the same `uv.lock`. The API image installs only the production environment and removes the Python base image's package-installation tools from the runtime filesystem.

FastAPI provides ASGI application composition and OpenAPI. Uvicorn serves HTTP. Pydantic Settings validates configuration. The base FastAPI 0.165 distribution pulls in `opentelemetry-api` as a framework dependency. FastAPI's automatic exporter setup requires an opt-in, and Uvibe ships without the SDK or exporters. [FastAPI package metadata](https://pypi.org/project/fastapi/0.165.0/), [FastAPI telemetry configuration](https://fastapi.tiangolo.com/advanced/opentelemetry/).

Compose provides PostgreSQL 18 for local development with a persistent volume and a private network. The package includes `psycopg[binary]` for compatibility with the intended persistence stack. Its CPython 3.14 wheels cover Apple silicon macOS and glibc Linux on ARM64 and x86-64, and bundle libpq. This makes installs independent of a host compiler, libpq headers, or distribution-specific libpq packages. Bundled libraries receive fixes through wheel updates. Reassess Psycopg's system-linked C installation before deployment if system-level libpq patching is required. [Psycopg installation guide](https://www.psycopg.org/psycopg3/docs/basic/install.html), [binary wheel metadata](https://pypi.org/project/psycopg-binary/3.3.9/#files).

## Feature ownership and dependency direction

Group business code under `uvibe.features` when an actual use case defines a boundary. Introduce only the components that the use case needs.

| Planned feature | Responsibility |
| --- | --- |
| `media_sources` | Identify and inspect authorized sources and apply source acquisition policy. |
| `conversions` | Own conversion requests, job state, and the application rules that coordinate processing. |
| `artifacts` | Own output metadata, private storage references, retention, and delivery. |
| `access` | Own actor identity and the policies that govern access to resources. |

- Domain code depends on domain concepts and stays independent of HTTP, persistence, task queues, and multimedia tools.
- Application code coordinates use cases and defines dependency contracts where it needs to request an external operation. Presentation delegates business operations to those use cases.
- Infrastructure implements the application's contracts. Bootstrap selects and wires concrete adapters. Feature-specific adapters can live with their feature. Reserve top-level infrastructure for integration concerns with runtime-wide responsibilities.
- Features communicate through explicitly public contracts. Keep implementation and persistence private and avoid dependency cycles. Give reusable code a named responsibility and owner.

The current Import Linter contract allows bootstrap to depend on configuration and infrastructure. Configuration and infrastructure remain independent of each other and of bootstrap. Domain independence, application-to-adapter direction, public feature contracts, private persistence, and cross-feature cycle checks become enforceable when the corresponding packages exist. Add these contracts with the first relevant code.

## Future runtimes and technology decisions

The API will validate and accept requests, invoke application use cases, and return job status or artifact access when applicable. The Worker Runtime will consume durable jobs and use the same feature modules for processing and state transitions. Persistence will use PostgreSQL, with migrations introduced alongside an actual schema. Private storage will hold generated artifacts under application ownership. The exact queue protocol, transaction boundaries, retry policy, and storage provider require separate validation.

Procrastinate is the preferred queue candidate. Evaluate persistence, transactional enqueue, retries, idempotency, crash recovery, and operational fit with the supported Python and PostgreSQL versions before adoption. Celery, Redis, RabbitMQ, SQLAlchemy, Alembic, yt-dlp, FFmpeg, FFprobe, telemetry instrumentation and exporters, external identity providers, and cloud object storage SDKs are deferred. The foundation contains the API runtime and local database infrastructure.

## Security responsibilities

The current API uses validated environment settings, production defaults that hide documentation, generic framework error responses, and lifecycle logs that carry no request content. The standard launch commands disable request access logging and proxy-header trust. The API container runs with a non-root UID, and Compose gives it a read-only filesystem and loopback host binding. CI requires read-only repository access.

The API currently joins the default Compose network for its loopback-published HTTP port. PostgreSQL joins the internal database network and publishes no host port. When a use case introduces persistence or durable jobs, decide which API and Worker Runtime connections it needs and grant database access and outbound network access separately.

Future capabilities need controls at the boundaries that own the risk.

- `media_sources` must prevent SSRF and enforce outbound network restrictions, including on redirects and resolved addresses.
- Conversion infrastructure must isolate multimedia processes, prevent command injection, and enforce resource limits on inputs, jobs, and processes.
- `access` must enforce authentication and authorization. `artifacts` must enforce private resource access and file retention across storage and delivery.
- Supply chain security must cover Python dependencies, container images, bundled system libraries, and future multimedia binaries. Maintain dependency and image updates, verify provenance where available, and assess vulnerabilities before release.
