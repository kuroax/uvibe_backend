FROM ghcr.io/astral-sh/uv:0.13.10@sha256:a3ea1357342c1a4bf9a0c53a3deb1b55379aefa037338d8113d5771efa01774f AS uv
FROM python:3.14.10-slim-trixie@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604 AS python-base

FROM python-base AS build
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
ENV UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy
COPY .python-version pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-build --no-install-project
COPY README.md ./
COPY src/ ./src/
RUN uv sync --locked --no-dev --no-build --no-editable

FROM build AS test-build
RUN uv sync --locked --no-build --no-editable

FROM python-base AS runtime-base
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
# Dependency installation uses uv in the build stage. Remove the base image's pip tooling.
RUN python -m pip uninstall --yes pip \
    && rm -rf /usr/local/lib/python3.14/ensurepip

FROM runtime-base AS multimedia-native
# Signed Debian snapshots freeze the native dependency closure for each platform.
# Snapshot Valid-Until must be disabled for historical indexes. Signatures remain required.
RUN rm /etc/apt/sources.list.d/debian.sources \
    && printf '%s\n' \
       'deb [check-valid-until=no] https://snapshot.debian.org/archive/debian/20261129T000000Z/ trixie main' \
       'deb [check-valid-until=no] https://snapshot.debian.org/archive/debian/20261129T000000Z/ trixie-updates main' \
       'deb [check-valid-until=no] https://snapshot.debian.org/archive/debian-security/20261129T000000Z/ trixie-security main' \
       > /etc/apt/sources.list.d/multimedia.list \
    && apt-get update -o Acquire::Retries=2 -o Acquire::https::Timeout=30 \
    && apt-get install -y --no-install-recommends ffmpeg=7:7.1.5-0+deb13u1 libseccomp2 \
    && rm -rf /var/lib/apt/lists/*
RUN --mount=type=bind,source=docker/trusted-fixtures.sh,target=/trusted-fixtures.sh \
    /bin/sh /trusted-fixtures.sh
FROM multimedia-native AS worker
COPY --from=build /app/.venv /app/.venv
USER 10001:10001
CMD ["/app/.venv/bin/python", "-m", "uvibe.bootstrap.worker"]

FROM worker AS verification
COPY --from=test-build /app/.venv /app/.venv
COPY tests/ ./tests/

FROM runtime-base AS runtime
COPY --from=build /app/.venv /app/.venv
USER 10001:10001
EXPOSE 8000
CMD ["/app/.venv/bin/uvicorn", "uvibe.bootstrap.api:create_app", "--factory", \
     "--host", "0.0.0.0", "--port", "8000", "--lifespan", "on", \
     "--no-access-log", "--no-proxy-headers"]
