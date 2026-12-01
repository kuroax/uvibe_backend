from dataclasses import replace
from ipaddress import ip_address

import pytest

from uvibe.features.media_sources.acquisition import (
    MAX_ADDRESSES,
    AcquisitionPolicy,
    AcquisitionRejected,
    Resolution,
)
from uvibe.features.media_sources.synthetic import SyntheticSourcePolicy

HOST = "origin.uvibe.test"
URL = f"https://{HOST}/media/one"
SOURCES = SyntheticSourcePolicy(frozenset({HOST}))
ANSWER = Resolution(HOST, ("8.8.8.8",), ("2606:4700::1111",), expires_at=8)


def test_request_authority_is_independent_of_synthetic_source_identity() -> None:
    for policy in (
        AcquisitionPolicy(),
        AcquisitionPolicy(sources=SOURCES),
        AcquisitionPolicy(sources=SOURCES, permits_source=lambda _: False),
        AcquisitionPolicy(
            sources=SyntheticSourcePolicy(),
            permits_source=lambda _: True,
        ),
    ):
        with pytest.raises(AcquisitionRejected, match="acquisition_scope_denied"):
            policy.assess(URL)


def test_synthetic_transport_rejects_a_valid_youtube_identity() -> None:
    policy = AcquisitionPolicy(SOURCES, permits_source=lambda _: True)
    with pytest.raises(AcquisitionRejected, match="acquisition_scope_denied"):
        policy.assess("https://youtube.com/watch?v=AbC_12-DeFA")


def test_bind_preserves_source_identity_authority_and_expiry() -> None:
    policy = AcquisitionPolicy(SOURCES, permits_source=lambda _: True)
    source = policy.assess(f"https://{HOST.upper()}:443/media/one")
    destination = policy.bind(source, ANSWER, now=1, deadline=5)
    assert destination.address == ip_address("8.8.8.8")
    assert destination.hostname == HOST
    assert destination.port == 443
    assert destination.request_target == "/media/one"
    assert destination.expires_at == 5
    assert destination.source.source_id == "one"
    assert not destination.source.candidate.execution_eligible
    v6_only = policy.bind(replace(source), replace(ANSWER, ipv4=()), now=1, deadline=10)
    assert v6_only.address == ip_address("2606:4700::1111")
    assert v6_only.expires_at == 8


@pytest.mark.parametrize(
    "answer",
    [
        replace(ANSWER, hostname="elsewhere.uvibe.test"),
        replace(ANSWER, expires_at=1),
        replace(ANSWER, expires_at=float("nan")),
        replace(ANSWER, ipv4=None),
        replace(ANSWER, ipv6=None),
        replace(ANSWER, ipv4=(), ipv6=()),
        replace(ANSWER, ipv4=tuple(f"8.8.8.{n}" for n in range(MAX_ADDRESSES))),
        replace(ANSWER, ipv4=("8.8.8.8", "127.1")),
        replace(ANSWER, ipv4=("8.8.8.8", "2606:4700::1111")),
        replace(ANSWER, ipv6=("2606:4700::1111%en0",)),
        replace(ANSWER, ipv6=("2606:4700::1111", "2606:4700:0:0:0:0:0:1111")),
    ],
)
def test_incomplete_malformed_oversized_or_stale_resolution(answer: Resolution) -> None:
    policy = AcquisitionPolicy(SOURCES, permits_source=lambda _: True)
    with pytest.raises(AcquisitionRejected, match="invalid_resolution"):
        policy.bind(policy.assess(URL), answer, now=1, deadline=5)


@pytest.mark.parametrize(
    "answer",
    [
        replace(ANSWER, ipv4=("8.8.8.8", "127.0.0.1")),
        replace(ANSWER, ipv6=("::ffff:8.8.8.8",)),
        replace(ANSWER, ipv6=("fd00::1",)),
    ],
)
def test_entire_mixed_address_set_is_denied(answer: Resolution) -> None:
    policy = AcquisitionPolicy(SOURCES, permits_source=lambda _: True)
    with pytest.raises(AcquisitionRejected, match="destination_denied"):
        policy.bind(policy.assess(URL), answer, now=1, deadline=5)
