from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from uvibe.features.media_sources.acquisition import AcquisitionRejected
from uvibe.features.media_sources.scoped import AcquisitionGrant, TransferScope
from uvibe.features.media_sources.vimeo import VIMEO, VimeoGrant, VimeoMediaPolicy, VimeoMediaRoute
from uvibe.infrastructure.acquisition import AuthenticatedJsonGet
from uvibe.infrastructure.vimeo import _read_token


@pytest.fixture
def authority():
    start = datetime(2026, 1, 1, tzinfo=UTC)
    media = VimeoMediaPolicy(
        "10",
        VimeoMediaRoute("download.fetch.test", "/exact.mp4", frozenset({"sig", "version"})),
        VimeoMediaRoute("cdn.fetch.test", "/part.mp4", frozenset({"sig"})),
    )
    grant = AcquisitionGrant(
        uuid4(),
        uuid4(),
        "vimeo.fetch.test",
        "/10",
        TransferScope(
            VIMEO, "10", ("vimeo.fetch.test", "download.fetch.test", "cdn.fetch.test"), 65536
        ),
        start,
        start + timedelta(minutes=5),
    )
    return VimeoGrant(grant, "20", media)


def test_exact_signed_target_and_redacted_request(authority):
    query = "version=1&sig=A%2fB%2B+Z"
    url = f"https://download.fetch.test/exact.mp4?{query}"
    authority.media.require_download(url)
    assessment = authority.media.assess(url)
    assert assessment.candidate.query == query
    assert query not in repr(assessment)
    request = AuthenticatedJsonGet(url, b"fixture-value", b"application/json")
    assert b"fixture-value".decode() not in repr(request) and query not in repr(request)


@pytest.mark.parametrize(
    "suffix",
    [
        "?version=1&sig=A&sig=B",
        "?version=1&%73ig=A",
        "?version=1&sig=A%26version%3d2",
        "?version=1&sig=a;extra=b",
        "?sig=A",
    ],
)
def test_signed_query_requires_unambiguous_approved_shape(authority, suffix):
    with pytest.raises(AcquisitionRejected, match="^vimeo_download_scope_denied$"):
        authority.media.require_download(f"https://download.fetch.test/exact.mp4{suffix}")


def test_vimeo_authority_binds_exact_principal_and_window(authority):
    grant = authority.acquisition
    url = "https://vimeo.fetch.test/10"
    authority.authorize(url, grant, grant.valid_from)
    for changed, now in (
        (replace(grant, principal_id=uuid4()), grant.valid_from),
        (replace(grant, acquisition_id=uuid4()), grant.valid_from),
        (grant, grant.valid_until),
    ):
        with pytest.raises(AcquisitionRejected, match="^vimeo_grant_denied$"):
            authority.authorize(url, changed, now)


def test_secret_reader_rejects_other_readers_symlinks_and_header_breaks(tmp_path):
    directory = tmp_path / "secret"
    directory.mkdir(mode=0o700)
    token = directory / "token"
    token.write_bytes(b"test-only-value\n")
    token.chmod(0o400)
    assert _read_token(directory) == b"test-only-value"
    token.chmod(0o440)
    with pytest.raises(AcquisitionRejected, match="^vimeo_secret_permissions$"):
        _read_token(directory)
    token.unlink()
    other = tmp_path / "other"
    other.write_bytes(b"value")
    token.symlink_to(other)
    with pytest.raises(AcquisitionRejected, match="^vimeo_secret_unavailable$"):
        _read_token(directory)
    token.unlink()
    token.write_bytes(b"value\r\n")
    token.chmod(0o400)
    with pytest.raises(AcquisitionRejected, match="^vimeo_secret_invalid$"):
        _read_token(directory)
