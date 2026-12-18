import pytest
from pydantic import ValidationError

from uvibe.bootstrap.samplecut import SampleCutSettings
from uvibe.config import Settings


def test_settings_have_production_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("UVIBE_ENVIRONMENT", raising=False)
    monkeypatch.delenv("UVIBE_LOG_LEVEL", raising=False)
    monkeypatch.delenv("UVIBE_TRUSTED_JOBS", raising=False)

    settings = Settings()

    assert settings.environment == "production"
    assert settings.log_level == "INFO"
    assert settings.trusted_jobs is False


def test_settings_read_process_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("UVIBE_ENVIRONMENT", "local")
    monkeypatch.setenv("UVIBE_LOG_LEVEL", "WARNING")

    settings = Settings()

    assert settings.environment == "local"
    assert settings.log_level == "WARNING"


@pytest.mark.parametrize(
    ("variable", "field"),
    [("UVIBE_ENVIRONMENT", "environment"), ("UVIBE_LOG_LEVEL", "log_level")],
)
def test_invalid_configuration_omits_raw_input(
    monkeypatch: pytest.MonkeyPatch, variable: str, field: str
) -> None:
    monkeypatch.delenv("UVIBE_ENVIRONMENT", raising=False)
    monkeypatch.delenv("UVIBE_LOG_LEVEL", raising=False)
    invalid_value = "unrecognized-setting-value"
    monkeypatch.setenv(variable, invalid_value)

    with pytest.raises(ValidationError) as error:
        Settings()

    assert error.value.errors(include_input=False)[0]["loc"] == (field,)
    assert invalid_value not in str(error.value)


@pytest.mark.parametrize("seconds", ["0", "31536001"])
def test_artifact_availability_requires_bounded_positive_seconds(
    monkeypatch: pytest.MonkeyPatch, seconds: str
) -> None:
    monkeypatch.setenv("UVIBE_ARTIFACT_AVAILABILITY_SECONDS", seconds)
    with pytest.raises(ValidationError, match="artifact_availability_seconds"):
        Settings()


def test_trusted_jobs_cannot_be_enabled_in_production(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("UVIBE_ENVIRONMENT", "production")
    monkeypatch.setenv("UVIBE_TRUSTED_JOBS", "true")
    monkeypatch.setenv("UVIBE_DATABASE_PASSWORD", "disposable")
    with pytest.raises(ValidationError, match="trusted jobs require local mode"):
        Settings()


def test_invalid_trusted_jobs_setting_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("UVIBE_ENVIRONMENT", "local")
    monkeypatch.setenv("UVIBE_TRUSTED_JOBS", "allow-external")
    with pytest.raises(ValidationError, match="trusted_jobs"):
        Settings()


def test_samplecut_sources_read_canonical_ids_and_durations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("UVIBE_SAMPLECUT_SOURCES", '{"0qyR7CCOY_w":285,"UvibeTest_2":137}')
    assert SampleCutSettings().samplecut_sources == {"0qyR7CCOY_w": 285, "UvibeTest_2": 137}


@pytest.mark.parametrize(
    "value",
    ["{}", '{"https://youtu.be/0qyR7CCOY_w":285}', '{"0qyR7CCOY_w":286}'],
)
def test_samplecut_sources_reject_invalid_scope(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("UVIBE_SAMPLECUT_SOURCES", value)
    with pytest.raises(ValidationError, match="samplecut_sources"):
        SampleCutSettings()
