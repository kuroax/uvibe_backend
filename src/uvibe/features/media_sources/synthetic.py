"""Reserved source identities used by the local acquisition harness."""

import re
from dataclasses import dataclass, field

from uvibe.features.media_sources.urls import (
    ExternalSourceCandidate,
    normalize_hostname,
    validate_source_url,
)

SYNTHETIC_PROVIDER = "synthetic"
_MEDIA_PATH = re.compile(r"/media/([a-zA-Z0-9_-]{1,128})")


@dataclass(frozen=True, slots=True)
class SourceAssessment:
    candidate: ExternalSourceCandidate
    source_id: str | None = field(repr=False)


@dataclass(frozen=True, slots=True)
class SyntheticSourcePolicy:
    hostnames: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if not isinstance(self.hostnames, frozenset) or any(
            host != normalize_hostname(host) or not host.endswith(".test")
            for host in self.hostnames
        ):
            raise ValueError("invalid synthetic source hosts")

    def assess(self, url: str) -> SourceAssessment:
        candidate = validate_source_url(url)
        if candidate.hostname in self.hostnames and candidate.query is None:
            match = _MEDIA_PATH.fullmatch(candidate.path)
            if match is not None:
                return SourceAssessment(candidate, match[1])
        return SourceAssessment(candidate, None)
