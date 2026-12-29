FROM ghcr.io/astral-sh/uv:0.13.10@sha256:a3ea1357342c1a4bf9a0c53a3deb1b55379aefa037338d8113d5771efa01774f AS uv
FROM python:3.14.10-slim-trixie@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604 AS python-base
FROM coredns/coredns:1.15.0@sha256:0a9d8c8ddf34347eb59aad9a8784f0710de88d6d112726d11d271f9bc6daca26 AS fixture-dns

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

FROM python-base AS fetch-build
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
ENV UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy
COPY .python-version pyproject.toml uv.lock ./
RUN uv sync --locked --only-group fetch --no-build

FROM python-base AS runtime-base
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
# Signed Debian snapshots freeze package updates and the native dependency closure.
# Snapshot Valid-Until must be disabled for historical indexes. Signatures remain required.
RUN snapshot=20261206T000000Z \
    && snapshot_options='check-valid-until=no signed-by=/usr/share/keyrings/debian-archive-keyring.gpg' \
    && openssl_version=3.5.10-1~deb13u1 \
    && rm /etc/apt/sources.list.d/debian.sources \
    && printf '%s\n' \
       "deb [$snapshot_options] https://snapshot.debian.org/archive/debian/$snapshot/ trixie main" \
       "deb [$snapshot_options] https://snapshot.debian.org/archive/debian/$snapshot/ trixie-updates main" \
       "deb [$snapshot_options] https://snapshot.debian.org/archive/debian-security/$snapshot/ trixie-security main" \
       > /etc/apt/sources.list.d/trixie-snapshot.list \
    && apt-get update -o APT::Update::Error-Mode=any -o Acquire::Retries=2 -o Acquire::https::Timeout=30 \
    && apt-get install -y --no-install-recommends \
       libssl3t64="$openssl_version" openssl="$openssl_version" openssl-provider-legacy="$openssl_version" \
       libzstd1=1.5.7+dfsg-1+deb13u1 \
    && rm -rf /var/lib/apt/lists/* \
    && python -m pip uninstall --yes pip \
    && rm -rf /usr/local/lib/python3.14/ensurepip

FROM runtime-base AS multimedia-native
RUN apt-get update -o APT::Update::Error-Mode=any -o Acquire::Retries=2 -o Acquire::https::Timeout=30 \
    && apt-get install -y --no-install-recommends ffmpeg=7:7.1.6-0+deb13u1 libseccomp2 \
    && rm -rf /var/lib/apt/lists/*
FROM multimedia-native AS trusted-fixtures
RUN --mount=type=bind,source=docker/trusted-fixtures.sh,target=/trusted-fixtures.sh \
    /bin/sh /trusted-fixtures.sh
FROM runtime-base AS worker
COPY --from=build /app/.venv /app/.venv
COPY --from=trusted-fixtures /opt/uvibe/fixtures /opt/uvibe/fixtures
RUN chmod 0555 /opt/uvibe/fixtures
USER 10001:10001
CMD ["/app/.venv/bin/python", "-m", "uvibe.bootstrap.worker"]

FROM multimedia-native AS executor
RUN install -d -m 0711 -o 10003 -g 10001 /run/uvibe-media
ENV PYTHONPATH=/app/src
COPY src/uvibe/pilot_media.py /app/src/uvibe/
COPY src/uvibe/infrastructure/processes.py /app/src/uvibe/infrastructure/
COPY src/uvibe/infrastructure/multimedia/executor.py src/uvibe/infrastructure/multimedia/ffmpeg.py src/uvibe/infrastructure/multimedia/inspection.py src/uvibe/infrastructure/multimedia/launcher.py src/uvibe/infrastructure/multimedia/protocol.py /app/src/uvibe/infrastructure/multimedia/
COPY src/uvibe/features/artifacts/application.py /app/src/uvibe/features/artifacts/
COPY src/uvibe/features/conversions/application.py src/uvibe/features/conversions/domain.py src/uvibe/features/conversions/media.py /app/src/uvibe/features/conversions/
COPY src/uvibe/features/media_sources/__init__.py /app/src/uvibe/features/media_sources/
USER 10003:10001
CMD ["/usr/local/bin/python", "-m", "uvibe.infrastructure.multimedia.executor"]

FROM trusted-fixtures AS verification
# Install into a fresh inode so upstream's file capability is not inherited.
RUN --mount=type=bind,from=fixture-dns,source=/coredns,target=/coredns \
    install -m 0555 /coredns /usr/local/bin/uvibe-coredns
COPY --from=test-build /app/.venv /app/.venv
COPY tests/ ./tests/
COPY docker/youtube_pilot/seal.py ./docker/youtube_pilot/
USER 10001:10001
CMD ["/app/.venv/bin/python", "-m", "uvibe.bootstrap.worker"]

FROM runtime-base AS fetch
RUN apt-get update -o APT::Update::Error-Mode=any -o Acquire::Retries=2 -o Acquire::https::Timeout=30 \
    && apt-get install -y --no-install-recommends libseccomp2 \
    && rm -rf /var/lib/apt/lists/*
ENV PYTHONPATH=/app/src:/app/fetch-libs
COPY --from=fetch-build /app/.venv/lib/python3.14/site-packages/ /app/fetch-libs/
COPY src/uvibe/infrastructure/acquisition.py src/uvibe/infrastructure/confinement.py /app/src/uvibe/infrastructure/
COPY src/uvibe/infrastructure/fetch/ /app/src/uvibe/infrastructure/fetch/
COPY src/uvibe/features/media_sources/__init__.py src/uvibe/features/media_sources/acquisition.py src/uvibe/features/media_sources/destinations.py src/uvibe/features/media_sources/synthetic.py src/uvibe/features/media_sources/scoped.py src/uvibe/features/media_sources/urls.py /app/src/uvibe/features/media_sources/
USER 10004:10001
CMD ["/usr/local/bin/python", "-m", "uvibe.infrastructure.fetch.runtime"]

FROM fetch-build AS yt-dlp-build
RUN uv sync --locked --only-group yt-dlp-evaluation --no-build

FROM fetch AS yt-dlp-evaluation
ENV YTDLP_NO_PLUGINS=1
COPY --from=yt-dlp-build /app/.venv/lib/python3.14/site-packages/ /app/yt-dlp-libs/
COPY tests/fixtures/yt_dlp_provider.py tests/fixtures/yt_dlp_evaluation.py /app/tests/fixtures/
ENV PYTHONPATH=/app/src:/app/fetch-libs:/app/yt-dlp-libs
CMD ["/usr/local/bin/python", "-m", "tests.fixtures.yt_dlp_provider"]

FROM denoland/deno:2.9.8@sha256:4b7a0491cc5de580af102c1e2ce34af23a845f17a1dd6c750aee29c9de935ff5 AS pilot-deno

FROM fetch-build AS youtube-pilot-build
RUN uv sync --locked --only-group yt-dlp-pilot --no-build

FROM runtime-base AS youtube-pilot-acquisition
COPY --from=pilot-deno /usr/bin/deno /usr/local/bin/deno
COPY --from=youtube-pilot-build /app/.venv/lib/python3.14/site-packages/ /app/pilot-libs/
COPY src/uvibe/features/media_sources/ /app/src/uvibe/features/media_sources/
COPY src/uvibe/pilot_media.py /app/src/uvibe/
COPY docker/youtube_pilot/acquire.py docker/youtube_pilot/policy.py docker/youtube_pilot/probe.py docker/youtube_pilot/session.py /app/pilot/
ENV PYTHONPATH=/app/src:/app/pilot-libs YTDLP_NO_PLUGINS=1 HOME=/scratch DENO_DIR=/scratch/deno
USER 10005:10005
CMD ["/usr/local/bin/python", "/app/pilot/acquire.py"]

FROM fetch AS youtube-local-producer
COPY --from=yt-dlp-build /app/.venv/lib/python3.14/site-packages/ /app/pilot-libs/
COPY src/uvibe/features/media_sources/ /app/src/uvibe/features/media_sources/
COPY src/uvibe/pilot_media.py /app/src/uvibe/
COPY src/uvibe/infrastructure/processes.py /app/src/uvibe/infrastructure/
COPY docker/youtube_pilot/acquire.py docker/youtube_pilot/runner.py docker/youtube_pilot/service.py /app/pilot/
COPY docker/youtube_pilot/proxy_channel.py /app/pilot/
ENV PYTHONPATH=/app/src:/app/pilot-libs YTDLP_NO_PLUGINS=1
USER 0:10001
CMD ["/usr/local/bin/python", "/app/pilot/service.py"]

FROM multimedia-native AS youtube-controlled-fixtures
RUN mkdir /fixtures \
    && ffmpeg -v error -f lavfi -i sine=frequency=330:duration=1:sample_rate=48000 \
       -c:a libopus -b:a 32k /fixtures/tone-a.webm \
    && ffmpeg -v error -f lavfi -i sine=frequency=660:duration=1:sample_rate=48000 \
       -c:a libopus -b:a 32k /fixtures/tone-b.webm

FROM youtube-local-producer AS youtube-local-verification
COPY tests/fixtures/youtube_local_provider.py /app/pilot/controlled_provider.py
COPY --from=youtube-controlled-fixtures /fixtures /opt/uvibe/youtube

FROM mitmproxy/mitmproxy:12.3.1@sha256:2711066c855659b5af8b1dbb84494ed3eff69b42ece439c60b4fe09a2db829d4 AS youtube-pilot-egress
COPY --from=fetch-build /app/.venv/lib/python3.14/site-packages/dns/ /app/pilot-libs/dns/
COPY src/uvibe/features/media_sources/ /app/src/uvibe/features/media_sources/
COPY src/uvibe/pilot_media.py /app/src/uvibe/
COPY docker/youtube_pilot/egress.py docker/youtube_pilot/policy.py /app/pilot/
COPY docker/youtube_pilot/proxy_channel.py docker/youtube_pilot/proxy_service.py /app/pilot/
ENV PYTHONPATH=/app/pilot:/app/src:/app/pilot-libs PYTHONDONTWRITEBYTECODE=1
USER 10006:10006
ENTRYPOINT ["/usr/local/bin/mitmdump"]

FROM runtime-base AS runtime
COPY --from=build /app/.venv /app/.venv
USER 10001:10001
EXPOSE 8000
CMD ["/app/.venv/bin/uvicorn", "uvibe.bootstrap.api:create_app", "--factory", \
     "--host", "0.0.0.0", "--port", "8000", "--lifespan", "on", \
     "--no-access-log", "--no-proxy-headers"]
