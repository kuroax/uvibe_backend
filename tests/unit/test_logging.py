import json
import logging
from datetime import datetime, timedelta

import pytest

from uvibe.infrastructure.observability.logging import configure_logging


def test_application_logs_are_structured_filtered_and_emitted_once(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    application_logger = logging.getLogger("uvibe")
    monkeypatch.setattr(application_logger, "handlers", [])
    monkeypatch.setattr(application_logger, "propagate", application_logger.propagate)
    initial_level = application_logger.level
    logger = application_logger.getChild("bootstrap.api")

    try:
        configure_logging("INFO")
        configure_logging("WARNING")
        logger.info("filtered")
        logger.warning("sample_event")
    finally:
        application_logger.setLevel(initial_level)

    (line,) = capsys.readouterr().err.splitlines()
    record = json.loads(line)
    assert datetime.fromisoformat(record.pop("timestamp")).utcoffset() == timedelta(0)
    assert record == {"level": "WARNING", "logger": "uvibe.bootstrap.api", "event": "sample_event"}
