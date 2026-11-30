from contextlib import closing
from importlib.metadata import version
from typing import Literal

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr, ValidationError

from uvibe.bootstrap.api import create_app
from uvibe.config import Settings


def test_local_openapi_describes_the_installed_app(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("UVIBE_ENVIRONMENT", "local")
    monkeypatch.setenv("UVIBE_LOG_LEVEL", "INFO")

    with TestClient(create_app()) as client:
        assert client.get("/docs").status_code == 200
        schema = client.get("/openapi.json")

    assert schema.status_code == 200
    assert schema.json()["info"] == {"title": "Uvibe Backend", "version": version("uvibe")}
    assert set(schema.json()["paths"]) == {"/health/live", "/health/ready"}


@pytest.mark.parametrize("environment", ["test", "production"])
def test_documentation_is_private_outside_local_mode(
    environment: Literal["test", "production"],
) -> None:
    with TestClient(create_app(Settings(environment=environment, log_level="INFO"))) as client:
        for path in ("/docs", "/openapi.json", "/redoc"):
            response = client.get(path)
            assert response.status_code == 404
            assert response.json() == {"detail": "Not Found"}


def test_liveness_does_not_require_startup() -> None:
    app = create_app(Settings(environment="test", log_level="INFO"))

    with closing(TestClient(app)) as client:
        response = client.get("/health/live")

    assert response.status_code == 200
    assert response.json() == {"status": "live"}
    assert response.headers["Cache-Control"] == "no-store"


def test_readiness_follows_the_application_lifespan() -> None:
    app = create_app(Settings(environment="test", log_level="INFO"))

    with closing(TestClient(app)) as client:
        before = client.get("/health/ready")
        with TestClient(app) as active_client:
            active = active_client.get("/health/ready")
        after = client.get("/health/ready")

    assert active.status_code == 200
    assert active.json() == {"status": "ready"}
    assert active.headers["Cache-Control"] == "no-store"
    for response in (before, after):
        assert response.status_code == 503
        assert response.json() == {"status": "not_ready"}
        assert response.headers["Cache-Control"] == "no-store"


def test_factory_rejects_an_invalid_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("UVIBE_ENVIRONMENT", "staging")
    monkeypatch.setenv("UVIBE_LOG_LEVEL", "INFO")

    with pytest.raises(ValidationError, match="environment"):
        create_app()


@pytest.mark.parametrize(
    "extra_fields",
    [
        {"provenance": "generated_fixture"},
        {"source_url": "https://catalog.example/clip/one?token=query-secret"},
        {"fixture": "https://catalog.example/clip/one?token=query-secret"},
    ],
)
def test_trusted_http_contract_rejects_client_source_claims(extra_fields: dict[str, str]) -> None:
    app = create_app(
        Settings(environment="local", trusted_jobs=True, database_password=SecretStr("disposable"))
    )
    # Skip lifespan so these rejected requests have no database connection.
    with closing(TestClient(app)) as client:
        response = client.post(
            "/conversions",
            json={"operation": "extract-mp3", "fixture": "av-mp4", **extra_fields},
            headers={"Idempotency-Key": "synthetic"},
        )
    assert response.status_code == 422
    assert response.json() == {"detail": "Invalid request"}
