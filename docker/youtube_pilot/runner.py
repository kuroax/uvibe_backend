"""Run one producer in the local service's restricted child identity."""

import os
import resource
import sys
from pathlib import Path

from acquire import Rejected, acquire

from uvibe.features.media_sources.pilot_attempt import AttemptGrant, Outcome, frame
from uvibe.infrastructure.confinement import restrict_socket_families


def main() -> None:
    workspace = Path(sys.argv[1])
    grant = AttemptGrant.decode((workspace / "grant").read_bytes())
    os.umask(0o077)
    os.environ.update(HOME=str(workspace), YTDLP_NO_PLUGINS="1")
    resource.setrlimit(resource.RLIMIT_CPU, (4, 4))
    resource.setrlimit(resource.RLIMIT_FSIZE, (grant.max_bytes, grant.max_bytes))
    restrict_socket_families(extraction=True)
    try:
        # The controlled image alone contains a provider driver. The production
        # target has no network or provider transport in this composition.
        if not Path("/app/pilot/controlled_provider.py").is_file():
            raise Rejected(Outcome.DENIED)
        from controlled_provider import setup  # type: ignore[import-not-found]

        result = acquire(grant, workspace, "", setup=setup)
    except Rejected as exc:
        response: dict[str, object] = {"outcome": exc.outcome}
    except Exception:
        response = {"outcome": Outcome.FAILED}
    else:
        response = {"outcome": Outcome.OK, **grant.binding(), **result}
    sys.stdout.buffer.write(frame(response))


if __name__ == "__main__":
    main()
