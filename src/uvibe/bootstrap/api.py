"""Composition root and operational HTTP surface of the API runtime."""

import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from functools import partial
from importlib.metadata import version
from uuid import uuid4

from fastapi import FastAPI, Request, Response
from fastapi import status as http_status
from fastapi.exceptions import RequestValidationError
from starlette.responses import JSONResponse

from uvibe.bootstrap.runtime import job_store
from uvibe.config import Settings
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import DatabaseUnavailable, JobStore
from uvibe.features.conversions.domain import Job
from uvibe.features.conversions.presentation import router
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.infrastructure.database.connections import database
from uvibe.infrastructure.observability.logging import configure_logging
from uvibe.infrastructure.queue import Queue

logger = logging.getLogger(__name__)
MAX_REQUEST_BYTES = 1024


def create_app(
    settings: Settings | None = None,
    *,
    storage: PrivateStorage | None = None,
    youtube_admission: Callable[[JobStore, str, YouTubeVideo], Awaitable[Job]] | None = None,
) -> FastAPI:
    settings = Settings() if settings is None else settings
    local_docs = settings.environment == "local"

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        configure_logging(settings.log_level)
        async with AsyncExitStack() as stack:
            if settings.database_password is not None:
                pool = await stack.enter_async_context(database(settings, "uvibe_api"))
                app.state.storage = storage or PrivateStorage(settings.storage_root)
                app.state.jobs = job_store(
                    pool,
                    Queue(),
                    settings,
                    app.state.storage,
                    single_submission=youtube_admission is not None,
                )
                if youtube_admission is not None:
                    app.state.submit_youtube = partial(youtube_admission, app.state.jobs)
                    app.state.youtube_only = True
            logger.info("api_started")
            app.state.ready = True
            try:
                yield
            finally:
                app.state.ready = False
                logger.info("api_stopped")

    app = FastAPI(
        title="Uvibe Backend",
        version=version("uvibe"),
        lifespan=lifespan,
        docs_url="/docs" if local_docs else None,
        redoc_url=None,
        openapi_url="/openapi.json" if local_docs else None,
        swagger_ui_oauth2_redirect_url=None,
    )
    app.state.ready = False

    if settings.trusted_jobs:
        app.include_router(router)

        @app.middleware("http")
        async def local_request(
            request: Request, call_next: Callable[[Request], Awaitable[Response]]
        ) -> Response:
            request.state.request_id = str(uuid4())
            if request.method == "POST" and request.url.path == "/conversions":
                size = request.headers.get("content-length", "")
                if not size.isascii() or not size.isdecimal() or len(size) > 10:
                    return JSONResponse({"detail": "Content-Length required"}, status_code=411)
                if int(size) > MAX_REQUEST_BYTES:
                    return JSONResponse({"detail": "Request too large"}, status_code=413)
            response = await call_next(request)
            response.headers["X-Request-ID"] = request.state.request_id
            response.headers["Cache-Control"] = "no-store"
            return response

    @app.exception_handler(DatabaseUnavailable)
    async def db_unavailable(request: Request, exc: DatabaseUnavailable) -> JSONResponse:
        logger.warning(
            "request_database_unavailable",
            extra={
                "request_id": getattr(request.state, "request_id", None),
            },
        )
        return JSONResponse({"detail": "Database unavailable"}, status_code=503)

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, exc: RequestValidationError) -> JSONResponse:
        return JSONResponse({"detail": "Invalid request"}, status_code=422)

    @app.get("/health/live", tags=["Health"])
    async def liveness(response: Response) -> dict[str, str]:
        response.headers["Cache-Control"] = "no-store"
        return {"status": "live"}

    @app.get(
        "/health/ready",
        tags=["Health"],
        responses={503: {"description": "The API or its required dependencies are unavailable"}},
    )
    async def readiness(request: Request, response: Response) -> dict[str, str]:
        response.headers["Cache-Control"] = "no-store"
        ready = False
        if request.app.state.ready:
            if settings.database_password is not None:
                try:
                    ready = bool(await request.app.state.jobs.ready())
                except DatabaseUnavailable:
                    logger.warning("readiness_database_unavailable")
            else:
                ready = settings.environment == "test"
        if ready:
            return {"status": "ready"}
        response.status_code = http_status.HTTP_503_SERVICE_UNAVAILABLE
        return {"status": "not_ready"}

    return app
