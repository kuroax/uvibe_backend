import logging
import socket

import pytest

from uvibe.features.media_sources import SourceProvenance
from uvibe.features.media_sources.destinations import (
    DestinationClass,
    all_addresses_public_unicast,
    classify_destination,
)
from uvibe.features.media_sources.synthetic import SyntheticSourcePolicy
from uvibe.features.media_sources.urls import (
    MAX_URL_LENGTH,
    InvalidSourceURL,
    URLRejection,
    validate_source_url,
)
from uvibe.features.media_sources.youtube import InvalidYouTubeSource, validate_youtube_source


@pytest.fixture(autouse=True)
def prohibit_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("offline source policy attempted network I/O")

    for name in (
        "socket",
        "create_connection",
        "getaddrinfo",
        "getnameinfo",
        "gethostbyname",
        "gethostbyname_ex",
        "gethostbyaddr",
    ):
        monkeypatch.setattr(socket, name, forbidden)


@pytest.mark.parametrize(
    ("url", "path", "query"),
    [
        ("HTTPS://ViDeO.CATALOG.Example:443/clip/Alpha-1", "/clip/Alpha-1", None),
        ("https://video.catalog.example", "", None),
        ("https://video.catalog.example?", "", ""),
        ("https://video.catalog.example/", "/", None),
        (
            "https://video.catalog.example/R%65sum%C3%A9?k=1+2&k=%2f&next=/a?b",
            "/R%65sum%C3%A9",
            "k=1+2&k=%2f&next=/a?b",
        ),
    ],
)
def test_valid_urls_preserve_resource_components(url: str, path: str, query: str | None) -> None:
    candidate = validate_source_url(url)
    assert candidate.hostname == "video.catalog.example"
    assert (candidate.path, candidate.query) == (path, query)
    assert candidate.provenance is SourceProvenance.EXTERNAL_CANDIDATE
    assert candidate.execution_eligible is False


@pytest.mark.parametrize(
    ("url", "reason"),
    [
        ("", URLRejection.LENGTH),
        ("/clip/one", URLRejection.SCHEME),
        ("//catalog.example/clip/one", URLRejection.SCHEME),
        ("http://catalog.example/clip/one", URLRejection.SCHEME),
        ("file:///clip/one", URLRejection.SCHEME),
        ("https:/catalog.example/clip/one", URLRejection.SCHEME),
        ("https:///clip/one", URLRejection.AUTHORITY),
        ("https://user:pass@catalog.example/", URLRejection.AUTHORITY),
        ("https://catalog%2eexample/", URLRejection.AUTHORITY),
        ("https://catalog.example:/", URLRejection.PORT),
        ("https://catalog.example:+443/", URLRejection.PORT),
        ("https://catalog.example:0443/", URLRejection.PORT),
        ("https://catalog.example:8443/", URLRejection.PORT),
        ("https://catalog.example:65536/", URLRejection.PORT),
        ("https://catalog.example:443:443/", URLRejection.PORT),
        (" https://catalog.example/", URLRejection.CHARACTERS),
        ("https://catalog.example/ ", URLRejection.CHARACTERS),
        ("https://catalog.example/\t", URLRejection.CHARACTERS),
        ("https://catalog.\nexample/", URLRejection.CHARACTERS),
        ("https://catalog.example/\x00", URLRejection.CHARACTERS),
        ("https://catalog.example/\\clip", URLRejection.CHARACTERS),
        ("https://catalog.example/#", URLRejection.FRAGMENT),
        ("https://catalog.example/a#", URLRejection.FRAGMENT),
        ("https://catalog.example/[]", URLRejection.PATH),
        ("https://catalog.example//clip", URLRejection.PATH),
        ("https://catalog.example/a/../b", URLRejection.PATH),
        ("https://catalog.example/a/%2e./b", URLRejection.PATH),
        ("https://catalog.example/a%2Fb", URLRejection.PATH),
        ("https://catalog.example/%5Cclip", URLRejection.PATH),
        ("https://catalog.example/%", URLRejection.PATH),
        ("https://catalog.example/%a", URLRejection.PATH),
        ("https://catalog.example/?q=%XY", URLRejection.QUERY),
        ("https://catalog.example/?q=%00", URLRejection.QUERY),
        ("https://catalog.example/?q=%7F", URLRejection.QUERY),
        ("https://catalog.example/?q=%C2%85", URLRejection.QUERY),
        ("https://catalog.example/?q=%E2%80%8B", URLRejection.QUERY),
        ("https://catalog.example/?q=%FF", URLRejection.QUERY),
        ("https://cátalog.example/", URLRejection.CHARACTERS),
        ("https://catalog。example/", URLRejection.CHARACTERS),
        ("https://xn--ctalog-pta.example/", URLRejection.HOSTNAME),
        ("https://catalog.example./", URLRejection.HOSTNAME),
        ("https://catalog..example/", URLRejection.HOSTNAME),
        ("https://_catalog.example/", URLRejection.HOSTNAME),
        ("https://-catalog.example/", URLRejection.HOSTNAME),
        ("https://catalog-.example/", URLRejection.HOSTNAME),
        ("https://catalog/", URLRejection.HOSTNAME),
        ("https://192.0.2.1/", URLRejection.HOSTNAME),
        ("https://0300.0.2.01/", URLRejection.HOSTNAME),
        ("https://0xc0.0x2/", URLRejection.HOSTNAME),
        ("https://3221225985/", URLRejection.HOSTNAME),
        ("https://[2001:db8::4]/", URLRejection.AUTHORITY),
        ("https://[2001:db8::4%25scope]/", URLRejection.AUTHORITY),
    ],
)
def test_strict_url_rejections(url: str, reason: URLRejection) -> None:
    with pytest.raises(InvalidSourceURL) as failure:
        validate_source_url(url)
    assert failure.value.reason is reason


def test_url_and_hostname_length_bounds() -> None:
    prefix = "https://catalog.example/"
    boundary = prefix.ljust(MAX_URL_LENGTH, "a")
    validate_source_url(boundary)
    with pytest.raises(InvalidSourceURL, match=URLRejection.LENGTH):
        validate_source_url(boundary + "a")
    labels = ["a" * 63] * 3 + ["b" * 61]
    validate_source_url(f"https://{'.'.join(labels)}")
    for name in (f"{'a' * 64}.example", ".".join([*labels[:-1], "b" * 62])):
        with pytest.raises(InvalidSourceURL, match=URLRejection.HOSTNAME):
            validate_source_url(f"https://{name}")


def test_non_text_values_never_enter_the_url_parser() -> None:
    with pytest.raises(InvalidSourceURL, match=URLRejection.CHARACTERS):
        validate_source_url(b"https://catalog.example/")


@pytest.mark.parametrize(
    "host", ["*.test", "UPPER.test", "catalog.test.", "catalog.example", "youtube.com"]
)
def test_synthetic_source_policy_requires_exact_reserved_hosts(host: str) -> None:
    with pytest.raises(ValueError):
        SyntheticSourcePolicy(frozenset({host}))


def test_synthetic_source_policy_defaults_closed_and_requires_an_immutable_allowlist() -> None:
    assert SyntheticSourcePolicy().assess("https://catalog.test/media/one").source_id is None
    with pytest.raises(ValueError):
        SyntheticSourcePolicy({"catalog.test"})


@pytest.mark.parametrize(
    "address",
    [
        "0.0.0.0",  # noqa: S104 - Classifier input for the unspecified address.
        "0.1.2.3",
        "10.0.0.1",
        "100.64.0.1",
        "100.127.255.254",
        "127.0.0.1",
        "168.63.129.16",
        "169.254.169.254",
        "172.16.0.1",
        "192.0.0.9",
        "192.0.2.1",
        "192.31.196.1",
        "192.52.193.1",
        "192.88.99.2",
        "192.168.0.1",
        "192.175.48.1",
        "198.19.0.1",
        "198.51.100.1",
        "203.0.113.1",
        "224.0.0.1",
        "240.0.0.1",
        "255.255.255.255",
        "::",
        "::1",
        "::192.0.2.1",
        "::ffff:192.0.2.1",
        "::ffff:11.22.33.44",
        "::ffff:b16:212c",
        "64:ff9b::b16:212c",
        "64:ff9b:1::1",
        "100::1",
        "100:0:0:1::1",
        "2001::1",
        "2001:1::1",
        "2001:2::1",
        "2001:db8::1",
        "2002:c000:0201::1",
        "2620:4f:8000::1",
        "3fff::1",
        "5f00::1",
        "fd00:ec2::254",
        "fe80::1",
        "fec0::1",
        "ff02::1",
        "fe80::1%scope",
        "2600:1234::1%scope",
        "2600:1234::5efe:c000:0201",
        "2600:1234::200:5efe:b16:212c",
    ],
)
def test_prohibited_destinations(address: str) -> None:
    assert classify_destination(address) is DestinationClass.PROHIBITED


@pytest.mark.parametrize("address", [" 192.0.2.1", "192.000.2.1", "[2001:db8::1]", "example.test"])
def test_invalid_destinations(address: str) -> None:
    assert classify_destination(address) is DestinationClass.INVALID


def test_all_synthetic_answers_must_be_public_unicast() -> None:
    # Numeric samples represent public space and are used solely as offline classifier inputs.
    public = ("11.22.33.44", "2600:1234::1")
    assert all_addresses_public_unicast(public)
    assert not all_addresses_public_unicast(())
    assert not all_addresses_public_unicast(iter(()))
    assert not all_addresses_public_unicast((*public, "192.0.2.1"))
    assert not all_addresses_public_unicast(("fd00::1", *public))
    assert not all_addresses_public_unicast((*public, "bad-address"))


def test_redirect_location_gets_a_fresh_policy_decision() -> None:
    policy = SyntheticSourcePolicy(frozenset({"catalog.test"}))
    first = policy.assess("https://catalog.test/media/one")
    same_origin = policy.assess("https://catalog.test/media/two")
    assert (first.source_id, same_origin.source_id) == ("one", "two")
    for location in (
        "https://other.test/media/two",
        "https://catalog.test/media/two?",
        "https://catalog.test/media/two?token=value",
        "https://catalog.test/media/t%77o",
        "https://catalog.test/media/two/extra",
        "https://catalog.test/Media/two",
    ):
        assert policy.assess(location).source_id is None
    for location in ("http://catalog.test/media/two", "//catalog.test/media/two", "/media/two"):
        with pytest.raises(InvalidSourceURL, match=URLRejection.SCHEME):
            policy.assess(location)


def test_sensitive_url_components_are_omitted_from_logs_and_errors(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    result = validate_source_url("https://catalog.test/private-path?token=query-secret")
    recognized = SyntheticSourcePolicy(frozenset({"catalog.test"})).assess(
        "https://catalog.test/media/private-id"
    )
    with pytest.raises(InvalidSourceURL) as failure:
        validate_source_url("https://catalog.example/private-path?token=query-secret%FF")

    rendered = f"{result!r} {recognized!r} {failure.value!r} {failure.value}"
    for sensitive in ("private-path", "private-id", "query-secret"):
        assert sensitive not in rendered
    assert caplog.records == []


@pytest.mark.parametrize(
    "url",
    [
        "https://youtube.com/watch?v=AbC_12-DeFA",
        "https://www.youtube.com/watch?v=AbC_12-DeFA",
        "HTTPS://WWW.YouTube.Com:443/watch?v=AbC_12-DeFA",
        "https://youtu.be/AbC_12-DeFA",
        "https://youtu.be/AbC_12-DeFA?si=share&t=12s",
        "https://youtube.com/shorts/AbC_12-DeFA",
        "https://www.youtube.com/shorts/AbC_12-DeFA?feature=shared",
        "https://www.youtube.com/watch?v=AbC_12-DeFA&si=share",
        "https://www.youtube.com/shorts/AbC_12-DeFA",
    ],
)
def test_youtube_forms_share_one_offline_identity(url: str) -> None:
    identity = validate_youtube_source(url)
    assert identity.video_id == "AbC_12-DeFA"
    assert identity.canonical_url == "https://www.youtube.com/watch?v=AbC_12-DeFA"
    assert validate_youtube_source(identity.canonical_url) == identity
    assert validate_youtube_source(identity.canonical_url.lower()) != identity
    assert identity.provenance is SourceProvenance.EXTERNAL_CANDIDATE
    assert identity.execution_eligible is False
    assert identity.video_id not in repr(identity)


@pytest.mark.parametrize(
    "query",
    [
        "v=mwC_neW0v-c&list=PL7jzOyEOhW7BhSr3ZLC_LRhY60m1unHhg&index=27",
        "index=27&v=mwC_neW0v-c&list=PL7jzOyEOhW7BhSr3ZLC_LRhY60m1unHhg",
        "v=mwC_neW0v-c&list=PL7jzOyEOhW7BhSr3ZLC_LRhY60m1unHhg",
        "v=mwC_neW0v-c&index=27",
    ],
)
def test_youtube_watch_discards_playback_context(query: str) -> None:
    identity = validate_youtube_source(f"https://www.youtube.com/watch?{query}")
    assert identity.video_id == "mwC_neW0v-c"
    assert identity.canonical_url == "https://www.youtube.com/watch?v=mwC_neW0v-c"


@pytest.mark.parametrize(
    "url",
    [
        "https://vimeo.com/12345678901",
        "https://example.com/watch?v=AbC_12-DeFA",
        "https://youtube.com.evil.test/watch?v=AbC_12-DeFA",
        "https://m.youtube.com/watch?v=AbC_12-DeFA",
        "https://youtube.com./watch?v=AbC_12-DeFA",
        "https://youtube.com@evil.test/watch?v=AbC_12-DeFA",
        "https://evil.test@youtube.com/watch?v=AbC_12-DeFA",
        "https://youtube.com:444/watch?v=AbC_12-DeFA",
        "http://youtube.com/watch?v=AbC_12-DeFA",
        "AbC_12-DeFA",
        "https://youtube.com/watch",
        "https://youtube.com/watch?",
        "https://youtube.com/watch?V=AbC_12-DeFA",
        "https://youtube.com/watch?v=AbC_12-DeFA&v=AbC_12-DeFA",
        "https://youtube.com/watch?list=PLx&index=27",
        "https://youtube.com/watch?v=AbC_12-DeFA&list=",
        "https://youtube.com/watch?v=AbC_12-DeFA&list=PLx&list=PLx",
        "https://youtube.com/watch?v=AbC_12-DeFA&list=%50Lx",
        "https://youtube.com/watch?v=AbC_12-DeFA&index=1&index=2",
        "https://youtube.com/watch?v=AbC_12-DeFA&index=-2",
        "https://youtube.com/watch?v=AbC_12-DeFA&index=%32",
        "https://youtube.com/watch?v=AbC_12-DeFA&redirect=example.com",
        "https://youtube.com/watch?v=AbC_12-DeFA;list=PLx",
        "https://youtube.com/watch?v=AbC_12-DeFA&",
        "https://youtube.com/watch?v=AbC_12-DeF",
        "https://youtube.com/watch?v=AbC_12-DeFAA",
        "https://youtube.com/watch?v=%41bC_12-DeFA",
        "https://youtube.com/watch?v=AbC+12-DeFA",
        "https://youtube.com/watch?v=AbC_12-DeFA#t=1",
        "https://youtube.com/playlist?list=PLx",
        "https://youtube.com/channel/AbC_12-DeFA",
        "https://youtube.com/live/AbC_12-DeFA",
        "https://youtube.com/embed/AbC_12-DeFA",
        "https://youtube.com/shorts/AbC_12-DeFA/",
        "https://youtube.com/%73horts/AbC_12-DeFA",
        "https://youtu.be/AbC_12-DeFA?",
        "https://youtu.be/AbC_12-DeFA?si=share&si=duplicate",
        "https://youtu.be/AbC_12-DeFA?v=AbC_12-DeFA",
        "https://youtu.be/extra/AbC_12-DeFA",
    ],
)
def test_youtube_rejects_unsupported_and_ambiguous_sources(url: str) -> None:
    with pytest.raises((InvalidSourceURL, InvalidYouTubeSource)) as failure:
        validate_youtube_source(url)
    assert url not in str(failure.value)
