import asyncio
from typing import cast
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from uvibe.features.conversions.application import Conversions, ProcessingFailed
from uvibe.features.conversions.domain import Attempt, Dispatch, Failure, MediaRequest, Operation
from uvibe.features.conversions.processing import TrustedProcessor
from uvibe.features.media_sources import Fixture, SourceProvenance
from uvibe.features.media_sources.providers import ProviderPolicy, SourcePolicy


def test_generated_fixture_provenance_is_tied_to_the_fixture_catalog() -> None:
    assert Fixture("av-mp4") is Fixture.AV_MP4
    assert Fixture.AV_MP4.provenance is SourceProvenance.GENERATED_FIXTURE


def test_external_candidates_cannot_enter_submission_or_processing() -> None:
    policy = SourcePolicy((ProviderPolicy("catalog", frozenset({"catalog.example"}), "/clip/"),))
    candidate = policy.assess("https://catalog.example/clip/one").candidate
    store = AsyncMock()
    conversions = Conversions(store)
    open_fixture = Mock()
    storage = Mock()
    media = Mock()
    processor = TrustedProcessor(storage, 1, 0, media, open_fixture)
    checkpoint = AsyncMock(return_value=True)
    dispatch = Dispatch(uuid4(), 1, 1)

    for supplied_workload in (
        candidate,
        MediaRequest(Operation.EXTRACT_MP3, cast("Fixture", candidate)),
        MediaRequest(Operation.EXTRACT_MP3, cast("Fixture", "av-mp4")),
        {"fixture": "av-mp4", "provenance": SourceProvenance.GENERATED_FIXTURE},
    ):
        with pytest.raises(ProcessingFailed) as submit_failure:
            asyncio.run(conversions.submit("synthetic", supplied_workload))
        assert submit_failure.value.failure is Failure.UNSUPPORTED
        with pytest.raises(ProcessingFailed) as execution_failure:
            attempt = Attempt(dispatch, uuid4(), uuid4(), supplied_workload)
            asyncio.run(processor.prepare(attempt, checkpoint))
        assert execution_failure.value.failure is Failure.UNSUPPORTED

    store.submit.assert_not_called()
    checkpoint.assert_not_called()
    open_fixture.assert_not_called()
    assert storage.mock_calls == media.mock_calls == []
