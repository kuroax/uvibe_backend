"""Offline stand-in for a guest controller. Emit a frame only after FFmpeg exits."""

import hashlib
import json
import subprocess  # noqa: S404 - Fixed FFmpeg command for generated test audio.
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from uvibe.features.media_sources.youtube_pilot import SYNTHETIC_PILOT_HOST as ORIGIN_HOST


def produce(
    root: Path,
    outcome: str,
    duration: float,
    input_bytes: int,
    acquisition: str,
    attempt: str,
    boundary: str,
) -> None:
    with TemporaryDirectory(dir=root, prefix="producer-") as temporary:
        path = Path(temporary) / "source.webm"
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
            payload = source.read(input_bytes + 1)
        if not 0 < len(payload) <= input_bytes:
            raise SystemExit("controlled audio exceeds handoff budget")
        digest = hashlib.sha256(payload).hexdigest()
        (root / "producer.json").write_text(
            json.dumps(
                {
                    "token": attempt,
                    "pid": producer.pid,
                    "status": status,
                    "scratch": temporary,
                    "bytes": len(payload),
                    "duration": duration,
                    "sha256": digest,
                }
            )
        )
        header = {
            "acquisition_id": acquisition,
            "conversion_token": attempt,
            "boundary_id": boundary,
            "video_id": "mwC_neW0v-c",
            "origin": f"https://{ORIGIN_HOST}",
            # Exercise independent media inspection with an understated controller duration.
            "duration": duration - 2 if outcome == "over-duration" else duration,
            "size": len(payload),
            "sha256": "0" * 64 if outcome == "mismatched" else digest,
        }
        sys.stdout.buffer.write(json.dumps(header).encode("ascii") + b"\n" + payload)
        sys.stdout.buffer.flush()
    if outcome == "failed-exit":
        raise SystemExit(7)


if __name__ == "__main__":
    _, directory, scenario, seconds, byte_limit, option, acquisition, attempt, boundary = sys.argv
    if option != "--handoff":
        raise SystemExit("missing handoff request")
    produce(
        Path(directory), scenario, float(seconds), int(byte_limit), acquisition, attempt, boundary
    )
