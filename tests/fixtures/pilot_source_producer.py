"""Offline stand-in for a guest controller. Emit a frame only after FFmpeg exits."""

import hashlib
import json
import subprocess  # noqa: S404 - Fixed FFmpeg command for generated test audio.
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

DURATION = 1.75
ORIGIN = "https://rr1---sn-test.googlevideo.com"


def produce(root: Path, outcome: str, acquisition: str, attempt: str, boundary: str) -> None:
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
                f"sine=frequency=713:sample_rate=48000:duration={DURATION}",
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
            payload = source.read(65537)
        if not 0 < len(payload) <= 65536:
            raise SystemExit("controlled audio exceeds handoff budget")
        (root / "producer.json").write_text(
            json.dumps(
                {
                    "token": attempt,
                    "pid": producer.pid,
                    "status": status,
                    "scratch": temporary,
                }
            )
        )
        header = {
            "acquisition_id": acquisition,
            "conversion_token": attempt,
            "boundary_id": boundary,
            "video_id": "mwC_neW0v-c",
            "origin": ORIGIN,
            "duration": DURATION,
            "size": len(payload),
            "sha256": "0" * 64 if outcome == "mismatched" else hashlib.sha256(payload).hexdigest(),
        }
        sys.stdout.buffer.write(json.dumps(header).encode("ascii") + b"\n" + payload)
        sys.stdout.buffer.flush()
    if outcome == "failed-exit":
        raise SystemExit(7)


if __name__ == "__main__":
    _, directory, scenario, option, acquisition, attempt, boundary = sys.argv
    if option != "--handoff":
        raise SystemExit("missing handoff request")
    produce(Path(directory), scenario, acquisition, attempt, boundary)
