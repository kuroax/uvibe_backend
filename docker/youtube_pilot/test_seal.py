import hashlib
import json
import os
from io import BytesIO
from pathlib import Path
from uuid import uuid4

import media
import pytest
import seal


@pytest.fixture
def handoff(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, bytes]:
    for folder in ("admitted", "acquired", "claim"):
        (tmp_path / folder).mkdir()
    data = b"descriptor-scoped pilot input"
    proxy = {
        "video_id": seal.VIDEO_ID,
        "size": len(data),
        "origin": "r1---sn-test.googlevideo.com",
        "sha256": hashlib.sha256(data).hexdigest(),
    }
    (tmp_path / "claim/proxy.json").write_text(json.dumps(proxy))
    client = proxy | {
        "mechanism": "yt-dlp",
        "provenance": "external_candidate",
        "extractor": "Youtube",
        "video_type": "not_live",
        "operation": "opus-to-mp3",
        "duration": 30,
    }
    (tmp_path / "acquired/receipt.json").write_text(json.dumps(client))
    (tmp_path / "acquired/source.webm").write_bytes(data)
    real_open = seal.open_regular
    monkeypatch.setattr(seal, "open_regular", lambda path, uid: real_open(path, os.getuid()))
    monkeypatch.setattr(os, "fchown", lambda fd, uid, gid: None)
    return tmp_path, data


def test_seal_binds_payload_to_both_receipts(handoff: tuple[Path, bytes]) -> None:
    root, data = handoff
    seal.seal(root)
    target = root / "admitted/source.webm"
    assert target.read_bytes() == data
    assert target.stat().st_mode & 0o777 == 0o400


def test_source_handoff_emits_attempt_binding_and_original_bytes(
    handoff: tuple[Path, bytes],
) -> None:
    root, data = handoff
    acquisition, claim, boundary = (str(uuid4()) for _ in range(3))
    output = BytesIO()
    seal.handoff(root, acquisition, claim, boundary, output)
    header, payload = output.getvalue().split(b"\n", 1)
    assert json.loads(header) == {
        "acquisition_id": acquisition,
        "conversion_token": claim,
        "boundary_id": boundary,
        "video_id": seal.VIDEO_ID,
        "origin": "https://r1---sn-test.googlevideo.com",
        "duration": 30,
        "size": len(data),
        "sha256": hashlib.sha256(data).hexdigest(),
    }
    assert payload == data


def test_disagreeing_provenance_receipt_is_rejected(handoff: tuple[Path, bytes]) -> None:
    root, _ = handoff
    proxy = root / "claim/proxy.json"
    proxy.write_text(json.dumps(json.loads(proxy.read_text()) | {"video_id": "other"}))
    with pytest.raises(ValueError, match="receipts disagree"):
        seal.seal(root)


def test_payload_tampering_is_rejected(handoff: tuple[Path, bytes]) -> None:
    root, data = handoff
    (root / "acquired/source.webm").write_bytes(b"x" * len(data))
    with pytest.raises(ValueError, match="integrity check failed"):
        seal.seal(root)
    assert not (root / "admitted/receipt.json").exists()


def test_receipt_size_must_be_an_integer(handoff: tuple[Path, bytes]) -> None:
    root, data = handoff
    receipt = root / "acquired/receipt.json"
    receipt.write_text(json.dumps(json.loads(receipt.read_text()) | {"size": float(len(data))}))
    with pytest.raises(ValueError, match="receipts disagree"):
        seal.seal(root)


def test_media_admission_independently_verifies_sealed_bytes(
    handoff: tuple[Path, bytes], monkeypatch: pytest.MonkeyPatch
) -> None:
    root, data = handoff
    seal.seal(root)
    monkeypatch.setattr(media, "RECEIPT", root / "admitted/receipt.json")
    path = root / "admitted/source.webm"
    with media.open_media(path) as file:
        measured, duration = media.authorize(file)
    assert (measured.size, measured.sha256, duration) == (
        len(data),
        hashlib.sha256(data).hexdigest(),
        30,
    )
    path.chmod(0o600)
    path.write_bytes(b"x" * len(data))
    with media.open_media(path) as file, pytest.raises(ValueError, match="pilot grant"):
        media.authorize(file)
