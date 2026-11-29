FROM ghcr.io/astral-sh/uv:0.13.10@sha256:a3ea1357342c1a4bf9a0c53a3deb1b55379aefa037338d8113d5771efa01774f AS uv
FROM python:3.14.10-slim-trixie@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /lab
ENV UV_PYTHON_DOWNLOADS=never PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-build
ADD --chmod=0444 --checksum=sha256:d1f91ba563f92376c631a7d88cb54a5fdc849d5ff104fcc6d157a8a1227f779f \
    https://raw.githubusercontent.com/procrastinate-org/procrastinate/3.11.0/procrastinate/sql/schema.sql /lab/3.11-schema.sql
COPY probe.py ./
USER 10001:10001
