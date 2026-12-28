"""Offline stand-in for a guest controller. Emit a frame only after FFmpeg exits."""

import hashlib
import json
import os
import subprocess  # noqa: S404 - Fixed FFmpeg command for generated test audio.
import sys
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from docker.youtube_pilot import seal
from uvibe.features.media_sources.pilot_attempt import HEADER_BYTES, AttemptGrant, frame, read_frame
from uvibe.features.media_sources.youtube_pilot import SYNTHETIC_PILOT_HOST as ORIGIN_HOST


def produce(
    root: Path,
    outcome: str,
    duration: float,
    grant: AttemptGrant,
) -> None:
    with TemporaryDirectory(dir=root, prefix="producer-") as temporary:
        workspace = Path(temporary)
        for name in ("acquired", "claim", "admitted"):
            (workspace / name).mkdir()
        path = workspace / "acquired/source.webm"
        with subprocess.Popen(  # noqa: S603 - Fixed local test command and scratch file.
            [
                "/usr/bin/ffmpeg",
                "-nostdin",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                f"sine=frequency=713:sample_rate=48000:duration={duration}",
                "-c:a",
                "libopus",
                "-b:a",
                "32k",
                "-vbr",
                "off",
                "-threads",
                "1",
                "-f",
                "webm",
                str(path),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ) as producer:
            try:
                status = producer.wait(timeout=5)
            except subprocess.TimeoutExpired:
                producer.kill()
                raise
        if status != 0:
            raise SystemExit("controlled audio generation failed")
        with path.open("rb") as source:
            payload = source.read(grant.max_bytes + 1)
        if not 0 < len(payload) <= grant.max_bytes:
            raise SystemExit("controlled audio exceeds handoff budget")
        digest = hashlib.sha256(payload).hexdigest()
        (root / "producer.json").write_text(
            json.dumps(
                {
                    "token": grant.conversion_token,
                    "pid": producer.pid,
                    "status": status,
                    "scratch": temporary,
                    "bytes": len(payload),
                    "duration": duration,
                    "sha256": digest,
                }
            )
        )
        claim = grant.binding() | {
            "origin": ORIGIN_HOST,
            "size": len(payload),
            "sha256": digest,
        }
        (workspace / "claim/proxy.json").write_text(json.dumps(claim))
        client = claim | {
            # Exercise independent media inspection with an understated controller duration.
            "duration": duration - 2 if outcome == "over-duration" else duration,
        }
        receipt = workspace / "acquired/receipt.json"
        receipt.write_text(json.dumps(client))
        # The fixtures share the test Worker's UID. The sealer still validates each inode.
        real_open = seal.open_regular
        with (
            patch.object(
                seal, "open_regular", side_effect=lambda path, _: real_open(path, os.getuid())
            ),
            patch.object(os, "fchown"),
        ):
            output = BytesIO()
            seal.handoff(workspace, grant, output)
        output.seek(0)
        header = output.readline()
        payload = output.read()
        if outcome == "mismatched":
            header = frame(read_frame(header) | {"review_id": grant.boundary_id})
        if outcome == "tampered-bytes":
            payload = bytes([payload[0] ^ 1]) + payload[1:]
        sys.stdout.buffer.write(header + payload)
        sys.stdout.buffer.flush()
    if outcome == "failed-exit":
        raise SystemExit(7)


if __name__ == "__main__":
    _, directory, scenario, seconds, option = sys.argv
    if option != "--handoff":
        raise SystemExit("missing handoff request")
    scope = AttemptGrant.decode(sys.stdin.buffer.read(HEADER_BYTES + 1))
    produce(Path(directory), scenario, float(seconds), scope)
