"""Structured logging for the Uvibe application namespace."""

import json
import logging
from datetime import UTC, datetime


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        event: dict[str, str | int | bool] = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "event": record.getMessage(),
        }
        for field in (
            "request_id",
            "job_id",
            "generation",
            "boundary_id",
            "outcome",
            "duration_ms",
            "forced",
            "affected_attempts",
            "artifact_id",
            "artifact_bytes",
            "expires_at",
            "reserved_attempts",
            "reserved_bytes",
            "requested_bytes",
            "available_bytes",
            "released_bytes",
            "cleanup_backlog",
            "storage_errno",
            "provider_http_status",
            "provider_error_code",
            "provider_retryable",
            "provider_retry_after",
            "provider_request_id",
        ):
            value = getattr(record, field, None)
            if value is not None:
                event[field] = value if isinstance(value, (bool, int)) else str(value)
        return json.dumps(event)


def configure_logging(level: str) -> None:
    for name in ("procrastinate", "psycopg.pool"):
        dependency = logging.getLogger(name)
        dependency.handlers = [logging.NullHandler()]
        dependency.propagate = False
    logger = logging.getLogger("uvibe")
    logger.setLevel(level)
    logger.propagate = False

    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
