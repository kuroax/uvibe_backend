import hashlib
import os
from pathlib import Path
from uuid import uuid4

import pytest

from uvibe.features.artifacts.application import Artifact, InvalidArtifact
from uvibe.features.artifacts.storage import PrivateStorage


def test_stage_descriptor_cannot_mutate_verified_bytes(tmp_path: Path) -> None:
    storage = PrivateStorage(tmp_path)
    storage.staging.mkdir()
    storage.objects.mkdir()
    content = b"verified payload"
    artifact = Artifact(uuid4(), len(content), hashlib.sha256(content).hexdigest())
    with storage.output(artifact.id) as writer:
        os.write(writer, content)
        storage.prepare(artifact)
        os.pwrite(writer, b"obsolete writer", 0)
    assert (storage.stage(artifact.id) / "verified").read_bytes() == content


def test_artifact_rejects_partial_bytes_and_unsafe_links(tmp_path: Path) -> None:
    storage = PrivateStorage(tmp_path)
    storage.staging.mkdir()
    storage.objects.mkdir()
    artifact = Artifact(uuid4(), 6, hashlib.sha256(b"output").hexdigest())
    with storage.output(artifact.id) as writer:
        os.write(writer, b"partial")
    with pytest.raises(InvalidArtifact):
        storage.prepare(artifact)
    storage.object_path(artifact.id).symlink_to(storage.stage(artifact.id) / "output")
    with pytest.raises(InvalidArtifact):
        storage.open_result(artifact)
