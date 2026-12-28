import hashlib
import json
import os
from dataclasses import replace
from io import BytesIO
from pathlib import Path
from uuid import uuid4

import media
import pytest
import seal

from uvibe.features.media_sources.pilot_attempt import AttemptGrant, HandoffRejected


@pytest.fixture
def handoff(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, bytes, AttemptGrant]:
    for folder in ("admitted", "acquired", "claim"):
        (tmp_path / folder).mkdir()
    data = b"descriptor-scoped pilot input"
    grant = AttemptGrant(
        *(str(uuid4()) for _ in range(6)),
        "ControlledB",
        ("r1---sn-test.googlevideo.com",),
        65536,
        4,
    )
    proxy = grant.binding() | {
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
        "duration": 3,
    }
    (tmp_path / "acquired/receipt.json").write_text(json.dumps(client))
    (tmp_path / "acquired/source.webm").write_bytes(data)
    real_open = seal.open_regular
    monkeypatch.setattr(seal, "open_regular", lambda path, uid: real_open(path, os.getuid()))
    monkeypatch.setattr(os, "fchown", lambda fd, uid, gid: None)
    return tmp_path, data, grant


def test_seal_binds_payload_to_both_receipts(handoff: tuple[Path, bytes, AttemptGrant]) -> None:
    root, data, grant = handoff
    seal.seal(root, grant)
    target = root / "admitted/source.webm"
    assert target.read_bytes() == data
    assert target.stat().st_mode & 0o777 == 0o400


def test_source_handoff_emits_attempt_binding_and_original_bytes(
    handoff: tuple[Path, bytes, AttemptGrant],
) -> None:
    root, data, grant = handoff
    output = BytesIO()
    seal.handoff(root, grant, output)
    header, payload = output.getvalue().split(b"\n", 1)
    assert json.loads(header) == grant.binding() | {
        "origin": "https://r1---sn-test.googlevideo.com",
        "duration": 3,
        "size": len(data),
        "sha256": hashlib.sha256(data).hexdigest(),
    }
    assert payload == data


def test_disagreeing_provenance_receipt_is_rejected(
    handoff: tuple[Path, bytes, AttemptGrant],
) -> None:
    root, _, grant = handoff
    proxy = root / "claim/proxy.json"
    proxy.write_text(json.dumps(json.loads(proxy.read_text()) | {"video_id": "other"}))
    with pytest.raises(ValueError, match="receipts disagree"):
        seal.seal(root, grant)


@pytest.mark.parametrize(
    "field", ["video_id", "review_id", "conversion_token", "processing_profile"]
)
def test_matching_receipts_cannot_override_grant(
    handoff: tuple[Path, bytes, AttemptGrant], field: str
) -> None:
    root, _, grant = handoff
    for path in (root / "claim/proxy.json", root / "acquired/receipt.json"):
        path.write_text(json.dumps(json.loads(path.read_text()) | {field: "mismatch"}))
    with pytest.raises(HandoffRejected, match="source_mismatch"):
        seal.handoff(root, grant, BytesIO())
    assert not list((root / "admitted").iterdir())


def test_legacy_launcher_retains_its_explicit_source_scope(
    handoff: tuple[Path, bytes, AttemptGrant],
) -> None:
    _, _, grant = handoff
    assert seal.launch_scope(BytesIO(grant.encode()), legacy=False) == grant
    with pytest.raises(ValueError, match="unapproved guest launcher scope"):
        seal.launch_scope(BytesIO(grant.encode()), legacy=True)
    authorized = replace(grant, video_id=seal.VIDEO_ID)
    legacy = json.loads(authorized.encode())
    del legacy["processing_profile"]
    legacy_file = BytesIO(json.dumps(legacy).encode() + b"\n")
    assert seal.launch_scope(legacy_file, legacy=True) == authorized


def test_payload_tampering_is_rejected(handoff: tuple[Path, bytes, AttemptGrant]) -> None:
    root, data, grant = handoff
    (root / "acquired/source.webm").write_bytes(b"x" * len(data))
    with pytest.raises(ValueError, match="integrity check failed"):
        seal.seal(root, grant)
    assert not (root / "admitted/receipt.json").exists()


def test_receipt_size_must_be_an_integer(handoff: tuple[Path, bytes, AttemptGrant]) -> None:
    root, data, grant = handoff
    receipt = root / "acquired/receipt.json"
    receipt.write_text(json.dumps(json.loads(receipt.read_text()) | {"size": float(len(data))}))
    with pytest.raises(HandoffRejected, match="acquisition_failed"):
        seal.seal(root, grant)


def test_media_admission_independently_verifies_sealed_bytes(
    handoff: tuple[Path, bytes, AttemptGrant], monkeypatch: pytest.MonkeyPatch
) -> None:
    root, data, grant = handoff
    # The legacy executor still requires its explicitly authorized video.
    monkeypatch.setattr(media, "OBJECT_ID", grant.video_id)
    seal.seal(root, grant)
    monkeypatch.setattr(media, "RECEIPT", root / "admitted/receipt.json")
    path = root / "admitted/source.webm"
    with media.open_media(path) as file:
        measured, duration = media.authorize(file)
    assert (measured.size, measured.sha256, duration) == (
        len(data),
        hashlib.sha256(data).hexdigest(),
        3,
    )
    path.chmod(0o600)
    path.write_bytes(b"x" * len(data))
    with media.open_media(path) as file, pytest.raises(ValueError, match="pilot grant"):
        media.authorize(file)
