"""Test-only yt-dlp extractor for Uvibe's disposable HTTPS provider."""

import errno
import os
import resource
import signal
import socket
from importlib.metadata import version
from pathlib import Path

from uvibe.features.media_sources.acquisition import AcquisitionRejected
from uvibe.features.media_sources.scoped import TransferScope
from uvibe.infrastructure.fetch.runtime import EVALUATION_SOURCES, main


async def select(url: str, scope: TransferScope) -> tuple[str, frozenset[str]]:
    # Import the evaluator and its library after Fetch installs seccomp.
    from yt_dlp.extractor.common import InfoExtractor

    from tests.fixtures.yt_dlp_evaluation import read_document, select_resource

    class SyntheticIE(InfoExtractor):
        _VALID_URL = r"https://one\.fetch\.test/media/(?P<id>eval-[a-z-]+)$"

        def __init__(self, document: bytes) -> None:
            super().__init__()
            self.document = document

        def _real_extract(self, url: str) -> object:
            source_id = self._match_id(url)
            if source_id == "eval-parser-cpu":
                print(f"Synchronous extractor entered {source_id}", flush=True)
                while True:
                    pass  # Bounded by the four-second hard CPU limit.
            if source_id in {"eval-parser-stall", "eval-parser-revoked", "eval-parser-silent"}:
                print(f"Synchronous extractor entered {source_id}", flush=True)
                while True:
                    signal.pause()  # No event-loop checkpoint even if a handler wakes this call.
            if source_id == "eval-fallback":
                self._downloader.urlopen("https://one.fetch.test/media/eval-fallback")
                raise AssertionError("yt-dlp network request unexpectedly returned")
            if source_id == "eval-success":
                assert version("yt-dlp") == "2026.11.23"
                assert not any("PASSWORD" in name or "DSN" in name for name in os.environ)
                assert not any(
                    Path(path).exists() for path in ("/trusted", "/state", "/run/postgresql")
                )
                for family in (socket.AF_INET, socket.AF_INET6):
                    try:
                        socket.socket(family, socket.SOCK_STREAM).close()
                    except PermissionError as exc:
                        assert exc.errno == errno.EPERM
                    else:
                        raise AssertionError("Internet socket created inside Fetch PID 1")
                try:
                    os.execve("/usr/bin/true", ["true"], {})  # noqa: S606
                except PermissionError as exc:
                    assert exc.errno == errno.EPERM
            result = read_document(self.document)
            fields = {"_type", "id", "duration", "formats"}
            if not isinstance(result, dict) or result.keys() - fields:
                raise AcquisitionRejected("invalid_synthetic_document")
            return result

    result = await select_resource(url, scope, SyntheticIE)
    if scope.source_id == "eval-success":
        assert sorted(path.name for path in Path("/run/uvibe-fetch").iterdir()) == ["fetch.sock"]
        peak = int(Path("/sys/fs/cgroup/memory.peak").read_text())
        print(f"Fetch cgroup memory peak after extraction {peak} bytes", flush=True)
    return result


if __name__ == "__main__":
    resource.setrlimit(resource.RLIMIT_CPU, (4, 4))
    main(sources=EVALUATION_SOURCES, select_resource=select)
