"""Strict, offline parsing and validation for prospective source URLs."""

import re
import unicodedata
from dataclasses import dataclass, field
from enum import StrEnum
from typing import ClassVar, Literal
from urllib.parse import unquote_to_bytes, urlsplit

from uvibe.features.media_sources import SourceProvenance

MAX_URL_LENGTH = 4096
_VISIBLE_ASCII = re.compile(r"[!-~]+")
_DNS_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_NUMERIC_LABEL = re.compile(r"(?:[0-9]+|0x[0-9a-f]*)")
_PCHAR = r"a-zA-Z0-9._~!$&'()*+,;=:@-"
_PATH = re.compile(rf"(?:[/{_PCHAR}]|%[a-fA-F0-9]{{2}})*")
_QUERY = re.compile(rf"(?:[/?{_PCHAR}]|%[a-fA-F0-9]{{2}})*")


class URLRejection(StrEnum):
    LENGTH = "invalid_url_length"
    CHARACTERS = "invalid_url_characters"
    SCHEME = "https_required"
    AUTHORITY = "invalid_url_authority"
    PORT = "default_https_port_required"
    HOSTNAME = "invalid_dns_hostname"
    FRAGMENT = "fragment_prohibited"
    PATH = "invalid_url_path"
    QUERY = "invalid_url_query"


class InvalidSourceURL(ValueError):
    def __init__(self, reason: URLRejection) -> None:
        super().__init__(reason.value)
        self.reason = reason


@dataclass(frozen=True, slots=True)
class ExternalSourceCandidate:
    """Validated URL components. Path and query may contain secrets."""

    hostname: str
    path: str = field(repr=False)
    query: str | None = field(repr=False)
    provenance: ClassVar[Literal[SourceProvenance.EXTERNAL_CANDIDATE]] = (
        SourceProvenance.EXTERNAL_CANDIDATE
    )
    execution_eligible: ClassVar[Literal[False]] = False


def normalize_hostname(hostname: str) -> str:
    if not hostname or len(hostname) > 253 or not hostname.isascii():
        raise InvalidSourceURL(URLRejection.HOSTNAME)
    hostname = hostname.lower()
    labels = hostname.split(".")
    # Require a multi-label DNS name and exclude legacy IPv4 number forms.
    if (
        len(labels) < 2
        or _NUMERIC_LABEL.fullmatch(labels[-1])
        or any(not _DNS_LABEL.fullmatch(label) or label.startswith("xn--") for label in labels)
    ):
        raise InvalidSourceURL(URLRejection.HOSTNAME)
    return hostname


def _check_component(component: str, grammar: re.Pattern[str], reason: URLRejection) -> str:
    if not grammar.fullmatch(component):
        raise InvalidSourceURL(reason)
    try:
        decoded = unquote_to_bytes(component).decode("utf-8")
    except UnicodeDecodeError:
        raise InvalidSourceURL(reason) from None
    if "\\" in decoded or any(unicodedata.category(char) in {"Cc", "Cf"} for char in decoded):
        raise InvalidSourceURL(reason)
    return decoded


def validate_source_url(url: str) -> ExternalSourceCandidate:
    if not isinstance(url, str):
        raise InvalidSourceURL(URLRejection.CHARACTERS)
    if not 0 < len(url) <= MAX_URL_LENGTH:
        raise InvalidSourceURL(URLRejection.LENGTH)
    # Check before urlsplit can discard whitespace or control characters.
    if not _VISIBLE_ASCII.fullmatch(url) or "\\" in url:
        raise InvalidSourceURL(URLRejection.CHARACTERS)
    if url[:8].lower() != "https://":
        raise InvalidSourceURL(URLRejection.SCHEME)
    if "#" in url:
        raise InvalidSourceURL(URLRejection.FRAGMENT)
    try:
        parsed = urlsplit(url)
    except ValueError:
        raise InvalidSourceURL(URLRejection.AUTHORITY) from None
    if not parsed.netloc or any(char in parsed.netloc for char in "@[]%"):
        raise InvalidSourceURL(URLRejection.AUTHORITY)
    host, separator, port = parsed.netloc.partition(":")
    if separator and port != "443":
        raise InvalidSourceURL(URLRejection.PORT)
    hostname = normalize_hostname(host)
    decoded_path = _check_component(parsed.path, _PATH, URLRejection.PATH)
    if (
        decoded_path.startswith("//")
        or "%2f" in parsed.path.lower()
        or any(segment in {".", ".."} for segment in decoded_path.split("/"))
    ):
        raise InvalidSourceURL(URLRejection.PATH)
    _check_component(parsed.query, _QUERY, URLRejection.QUERY)
    # Preserve raw component spelling and distinguish an absent and empty query.
    return ExternalSourceCandidate(hostname, parsed.path, parsed.query if "?" in url else None)
