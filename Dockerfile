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

FROM build AS verification
RUN uv sync --locked --no-build
COPY tests/ ./tests/

FROM python-base AS runtime
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
# Dependency installation uses uv in the build stage. Remove the base image's pip tooling.
RUN python -m pip uninstall --yes pip \
    && rm -rf /usr/local/lib/python3.14/ensurepip
COPY --from=build /app/.venv /app/.venv
USER 10001:10001
EXPOSE 8000
CMD ["/app/.venv/bin/uvicorn", "uvibe.bootstrap.api:create_app", "--factory", \
     "--host", "0.0.0.0", "--port", "8000", "--lifespan", "on", \
     "--no-access-log", "--no-proxy-headers"]
