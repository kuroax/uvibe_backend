"""Composition root and operational HTTP surface of the API runtime."""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from importlib.metadata import version

from fastapi import FastAPI, Request, Response
from fastapi import status as http_status

from uvibe.config import Settings
from uvibe.infrastructure.observability.logging import configure_logging

logger = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = Settings() if settings is None else settings
    local_docs = settings.environment == "local"

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        configure_logging(settings.log_level)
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

    @app.get("/health/live", tags=["Health"])
    async def liveness(response: Response) -> dict[str, str]:
        response.headers["Cache-Control"] = "no-store"
        return {"status": "live"}

    @app.get(
        "/health/ready",
        tags=["Health"],
        responses={503: {"description": "The application lifespan is inactive"}},
    )
    async def readiness(request: Request, response: Response) -> dict[str, str]:
        response.headers["Cache-Control"] = "no-store"
        if request.app.state.ready:
            return {"status": "ready"}
        response.status_code = http_status.HTTP_503_SERVICE_UNAVAILABLE
        return {"status": "not_ready"}

    return app
