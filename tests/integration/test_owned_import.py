"""Owned import verification with Linux filesystem operations and disposable PostgreSQL."""

import asyncio
import hashlib
import json
import os
import signal
import socket
import stat
import sys
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from io import BytesIO
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from psycopg.conninfo import conninfo_to_dict
from psycopg_pool import AsyncConnectionPool
from starlette.testclient import TestClient

from uvibe.bootstrap.api import create_app
from uvibe.config import Settings
from uvibe.features.conversions.application import ProcessingFailed
from uvibe.features.conversions.domain import MediaRequest, Operation
from uvibe.features.conversions.media import require_supported_source
from uvibe.features.media_sources.acquisition import AcquisitionRejected
from uvibe.features.media_sources.coordinator import AcquisitionCoordinator
from uvibe.features.media_sources.owned import (
    ExportMechanism,
    ImportedBytes,
    ImportGrant,
    LocalExportReceipt,
    OwnedImport,
)
from uvibe.features.media_sources.scoped import Principal
from uvibe.features.media_sources.youtube import YouTubeVideo, validate_youtube_source
from uvibe.infrastructure.database.acquisitions import PostgresAcquisitions
from uvibe.infrastructure.owned_input import reviewed_input
from uvibe.infrastructure.quarantine import LocalQuarantine

pytestmark = pytest.mark.skipif(
    sys.platform != "linux" or not os.getenv("UVIBE_OWNED_IMPORT_DSN"),
    reason="requires disposable PostgreSQL and the Linux private operator boundary",
)
VIDEO = validate_youtube_source("https://youtu.be/AbC_12-DeFA")


@dataclass
class Rig:
    store: PostgresAcquisitions
    quarantine: LocalQuarantine
    principal: Principal
    source: Path
    data: bytes

    @property
    def importer(self):
        return OwnedImport(self.store, self.quarantine)

    @property
    def lifecycle(self):
        return AcquisitionCoordinator(self.store, self.quarantine)

    @property
    def opener(self):
        return partial(reviewed_input, self.source.parent, self.source.name)

    async def grant(self, *, expired=False, max_bytes=65536):
        now = datetime.now(UTC)
        grant = ImportGrant(
            uuid4(),
            self.principal.id,
            VIDEO,
            LocalExportReceipt(
                ExportMechanism.SYNTHETIC_REVIEW,
                uuid4(),
                len(self.data),
                hashlib.sha256(self.data).hexdigest(),
            ),
            max_bytes,
            now - timedelta(minutes=2),
            now + timedelta(minutes=-1 if expired else 5),
        )
        await self.store.register_import(grant)
        return grant

    async def row(self, grant):
        async with self.store.pool.connection() as conn:
            cur = await conn.execute(
                """SELECT state, reserved_bytes, token, failure, fetch_boundary_id,
                          fetch_reserved_bytes, deletion_started_at, deleted_at
                   FROM uvibe.acquisitions WHERE id = %s""",
                (grant.acquisition_id,),
            )
            return await cur.fetchone()

    async def run(self, grant, opener=None):
        return await self.importer.run(
            self.principal, grant.acquisition_id, VIDEO, opener or self.opener
        )

    async def reference(self, grant):
        return await self.lifecycle.reference(self.principal, grant.acquisition_id)

    async def crash(self, mode, grant):
        child = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "tests.fixtures.crash_owned_import",
            mode,
            str(self.quarantine.root),
            str(self.principal.id),
            str(grant.acquisition_id),
            str(self.source),
            VIDEO.video_id,
        )
        assert await asyncio.wait_for(child.wait(), timeout=8) == -signal.SIGKILL


@asynccontextmanager
async def rig(tmp_path):
    quarantine = LocalQuarantine(tmp_path / "quarantine")
    quarantine.provision()
    folder = tmp_path / "reviewed"
    folder.mkdir(mode=0o700)
    source = folder / "owner-approved.bin"
    # This generated fixture is used as opaque bytes and is never submitted to a parser.
    data = Path("/opt/uvibe/fixtures/av-mp4.mp4").read_bytes()
    source.write_bytes(data)
    async with AsyncConnectionPool(
        os.environ["UVIBE_OWNED_IMPORT_DSN"], min_size=1, max_size=8, timeout=3, open=False
    ) as pool:
        yield Rig(
            PostgresAcquisitions(pool, partial_retention_seconds=0),
            quarantine,
            Principal(uuid4()),
            source,
            data,
        )


def test_private_command_seals_reviewed_bytes_in_network_none(tmp_path):
    async def scenario():
        async with rig(tmp_path) as r:
            dsn = conninfo_to_dict(os.environ["UVIBE_OWNED_IMPORT_DSN"])
            assert dsn["host"].startswith("/")
            assert "lo" in {name for _, name in socket.if_nameindex()}
            ipv4 = Path("/proc/net/route").read_text().splitlines()[1:]
            ipv6 = Path("/proc/net/ipv6_route").read_text().splitlines()
            assert all(route.split()[0] == "lo" for route in ipv4)
            assert all(route.split()[-1] == "lo" for route in ipv6)
            env = os.environ | {
                "UVIBE_ENVIRONMENT": "local",
                "UVIBE_DATABASE_HOST": dsn["host"],
                "UVIBE_DATABASE_PASSWORD": dsn["password"],
                "UVIBE_DATABASE_NAME": dsn["dbname"],
            }

            async def command(action, *args):
                child = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-m",
                    "uvibe.bootstrap.owned_import",
                    "--quarantine-root",
                    str(r.quarantine.root),
                    action,
                    "--principal",
                    str(r.principal.id),
                    *args,
                    env=env,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, stderr = await asyncio.wait_for(child.communicate(), timeout=8)
                assert child.returncode == 0, stderr
                return stdout.decode().strip()

            review = uuid4()
            digest = hashlib.sha256(r.data).hexdigest()
            identifier = await command(
                "authorize",
                "--video",
                "https://youtu.be/AbC_12-DeFA",
                "--mechanism",
                "synthetic_review",
                "--review-id",
                str(review),
                "--size",
                str(len(r.data)),
                "--max-bytes",
                "65536",
                "--sha256",
                digest,
                "--valid-seconds",
                "300",
            )
            await command(
                "import",
                "--id",
                identifier,
                "--video",
                VIDEO.canonical_url,
                "--input-directory",
                str(r.source.parent),
                "--name",
                r.source.name,
            )
            report = json.loads(await command("reference", "--id", identifier))
            grant = await r.store.import_grant(UUID(identifier))
            assert grant and grant.video == VIDEO and grant.evidence.review_id == review
            assert report["export_mechanism"] == "synthetic_review"
            assert report["video_id"] == VIDEO.video_id and report["final_origin"] is None
            assert (report["size"], report["sha256"]) == (len(r.data), digest)
            row = await r.row(grant)
            assert row[1] == len(r.data) and row[4:6] == (None, 0)
            sealed = await r.reference(grant)
            assert sealed and sealed.principal_id == r.principal.id
            path = r.quarantine.root / sealed.object_id.hex / "input"
            assert stat.S_IMODE(path.stat().st_mode) == 0o400
            r.source.write_bytes(b"replacement")
            assert path.read_bytes() == r.data
            with pytest.raises(ProcessingFailed):
                require_supported_source(MediaRequest(Operation.EXTRACT_MP3, sealed))
            with TestClient(create_app(Settings(environment="test"))) as client:
                assert client.get(f"/conversions/{identifier}/result").status_code == 404
                assert client.get(f"/conversions/{sealed.object_id}/result").status_code == 404
                assert client.post("/acquisitions").status_code == 404
            assert not await r.lifecycle.reference(Principal(uuid4()), grant.acquisition_id)
            await command("revoke", "--id", identifier)
            assert await r.reference(grant) is None
            assert await r.lifecycle.reconcile() == 1 and not path.exists()
            assert (await r.row(grant))[1] == 0

    asyncio.run(scenario())


def test_denied_authority_never_opens_input(tmp_path):
    def forbidden(_size):
        pytest.fail("input opened without admission")

    async def scenario():
        async with rig(tmp_path) as r:
            with pytest.raises(ValueError, match="invalid owned import authorization"):
                await r.grant(max_bytes=65537)
            grant = await r.grant()
            expired = await r.grant(expired=True)
            revoked = await r.grant()
            await r.store.revoke(revoked.acquisition_id)
            for principal, identifier, video in (
                (r.principal, uuid4(), VIDEO),
                (Principal(uuid4()), grant.acquisition_id, VIDEO),
                (r.principal, grant.acquisition_id, YouTubeVideo("abC_12-DeFA")),
                (r.principal, expired.acquisition_id, VIDEO),
                (r.principal, revoked.acquisition_id, VIDEO),
            ):
                with pytest.raises(AcquisitionRejected):
                    await r.importer.run(principal, identifier, video, forbidden)
            assert list(r.quarantine.root.glob("*/")) == []

    asyncio.run(scenario())


def test_concurrent_admission_is_charged_before_open(tmp_path):
    async def scenario():
        async with rig(tmp_path) as r:
            grants = [await r.grant() for _ in range(8)]
            with r.quarantine.access() as files:
                admitted = await asyncio.gather(
                    *(r.store.admit(grant, files.boundary_id) for grant in grants)
                )
                assert sum(admitted) == 4
                assert await r.lifecycle.reconcile() == 0
                for grant, accepted in zip(grants, admitted, strict=True):
                    assert (await r.row(grant))[1] == (65536 if accepted else 0)
                for grant in grants:
                    with pytest.raises(AcquisitionRejected):
                        await r.run(grant, lambda size: pytest.fail(f"opened {size} bytes"))
            assert await r.lifecycle.reconcile() == 4
            assert all(row[1] == 0 for row in await asyncio.gather(*(r.row(g) for g in grants)))

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "kind",
    [
        "directory",
        "fifo",
        "symlink",
        "hardlink",
        "socket",
        "device",
        "oversized",
        "wrong-bytes",
        "truncated",
        "mutation",
        "growth",
        "substitution",
    ],
)
def test_reject_unsafe_or_changed_source(tmp_path, kind):
    async def scenario():
        async with rig(tmp_path) as r:
            grant = await r.grant(max_bytes=len(r.data))
            name = r.source.with_name("other")
            opener = r.opener
            if kind == "directory":
                name.mkdir()
            elif kind == "fifo":
                os.mkfifo(name)
            elif kind == "symlink":
                name.symlink_to(r.source)
            elif kind == "hardlink":
                name.hardlink_to(r.source)
            elif kind == "device":
                opener = partial(reviewed_input, Path("/dev"), "null")
            elif kind == "oversized":
                name.write_bytes(r.data + b"x")
            elif kind == "wrong-bytes":
                name.write_bytes(bytes([r.data[0] ^ 1]) + r.data[1:])
            elif kind == "socket":
                with socket.socket(socket.AF_UNIX) as fixture:
                    fixture.bind(str(name))
            if name.exists():
                opener = partial(reviewed_input, name.parent, name.name)

            @contextmanager
            def changing(size):
                with r.opener(size) as source:
                    if kind == "truncated":
                        r.source.write_bytes(b"x")
                    yield source
                    if kind == "mutation":
                        r.source.write_bytes(r.data)
                    if kind == "growth":
                        with r.source.open("ab") as target:
                            target.write(b"x")
                    if kind == "substitution":
                        name.write_bytes(r.data)
                        name.replace(r.source)

            if kind in {"truncated", "mutation", "growth", "substitution"}:
                opener = changing
            assert not await r.run(grant, opener)
            assert (await r.row(grant))[1] == len(r.data)
            assert not await r.reference(grant)
            assert await r.lifecycle.reconcile() == 1
            assert (await r.row(grant))[1] == 0

    asyncio.run(scenario())


@pytest.mark.parametrize("loss", ["cancel", "revoke", "expiry", "fence"])
def test_authority_lost_after_copy_cannot_commit(tmp_path, loss):
    class FencedStore(PostgresAcquisitions):
        async def accept_import(self, grant, token, received):
            if loss == "cancel":
                assert await self.cancel(grant.acquisition_id, Principal(grant.principal_id))
            if loss == "revoke":
                await self.revoke(grant.acquisition_id)
            if loss in {"expiry", "fence"}:
                async with self.pool.connection() as conn:
                    if loss == "expiry":
                        await conn.execute(
                            "UPDATE uvibe.acquisitions SET valid_until = clock_timestamp() "
                            "WHERE id = %s",
                            (grant.acquisition_id,),
                        )
                    else:
                        await conn.execute(
                            "UPDATE uvibe.acquisitions SET attempt_until = started_at "
                            "WHERE id = %s",
                            (grant.acquisition_id,),
                        )
            assert not await super().accept_import(grant, uuid4(), received)
            return await super().accept_import(grant, token, received)

    async def scenario():
        async with rig(tmp_path) as r:
            grant = await r.grant()
            assert not await OwnedImport(
                FencedStore(r.store.pool, partial_retention_seconds=0),
                r.quarantine,
            ).run(r.principal, grant.acquisition_id, VIDEO, r.opener)
            assert (await r.row(grant))[1] == 65536
            assert await r.reference(grant) is None
            assert await r.lifecycle.reconcile() == 1

    asyncio.run(scenario())


def test_cancellation_during_stream_stops_before_next_read(tmp_path):
    class CancellingStore(PostgresAcquisitions):
        async def active(self, acquisition_id, token):
            if stream.tell():
                assert await self.cancel(acquisition_id, principal)
            return await super().active(acquisition_id, token)

    async def scenario():
        nonlocal stream, principal
        async with rig(tmp_path) as r:
            principal = r.principal
            r.data = r.data.ljust(16384, b"\0")
            stream = BytesIO(r.data)
            grant = await r.grant()

            @contextmanager
            def opener(size):
                assert size == len(r.data) and (stream.tell() == 0)
                yield stream

            assert not await OwnedImport(
                CancellingStore(r.store.pool, partial_retention_seconds=0),
                r.quarantine,
            ).run(r.principal, grant.acquisition_id, VIDEO, opener)
            assert stream.tell() == 8192
            assert await r.lifecycle.reconcile() == 1

    stream = principal = None
    asyncio.run(scenario())


@pytest.mark.parametrize("phase", ["before-seal", "after-seal", "after-delete"])
def test_real_process_death_and_reservation_settlement(tmp_path, phase):
    async def scenario():
        async with rig(tmp_path) as r:
            grant = await r.grant()
            if phase == "after-delete":
                assert await r.run(grant)
                await r.store.revoke(grant.acquisition_id)
            await r.crash(phase, grant)
            row = await r.row(grant)
            path = r.quarantine.root / row[2].hex / "input"
            if phase == "before-seal":
                assert path.read_bytes() == r.data
                assert row[:2] == ("transferring", 65536)
                assert not await r.reference(grant)
                assert not await r.store.accept_import(
                    grant, uuid4(), ImportedBytes(len(r.data), grant.evidence.expected_sha256)
                )
            if phase == "after-seal":
                assert row[:2] == ("sealed", len(r.data))
                assert await r.reference(grant) and path.read_bytes() == r.data
                assert await r.lifecycle.reconcile() == 0
                await r.store.revoke(grant.acquisition_id)
            if phase == "after-delete":
                assert not path.exists() and row[1] == len(r.data) and row[6] and not row[7]
                async with r.store.pool.connection() as conn:
                    await conn.execute(
                        "UPDATE uvibe.acquisitions SET cleanup_at = clock_timestamp() "
                        "WHERE id = %s",
                        (grant.acquisition_id,),
                    )
            assert await r.lifecycle.reconcile() == 1
            assert not path.exists()
            assert (await r.row(grant))[1] == 0
            assert await r.lifecycle.reconcile() == 0

    asyncio.run(scenario())


@pytest.mark.parametrize("event", ["missing", "corrupt", "expired", "retention"])
def test_integrity_and_retention_fail_closed(tmp_path, event):
    async def scenario():
        async with rig(tmp_path) as r:
            grant = await r.grant()
            assert await r.run(grant)
            sealed = await r.reference(grant)
            path = r.quarantine.root / sealed.object_id.hex / "input"
            if event == "missing":
                path.unlink()
            elif event == "corrupt":
                path.chmod(0o600)
                path.write_bytes(bytes(len(r.data)))
                path.chmod(0o400)
            else:
                async with r.store.pool.connection() as conn:
                    if event == "expired":
                        await conn.execute(
                            "UPDATE uvibe.acquisitions SET valid_until = clock_timestamp() "
                            "WHERE id = %s",
                            (grant.acquisition_id,),
                        )
                    else:
                        await conn.execute(
                            """UPDATE uvibe.acquisitions
                               SET finished_at = clock_timestamp() - interval '2 seconds',
                                   expires_at = clock_timestamp() - interval '1 second'
                               WHERE id = %s""",
                            (grant.acquisition_id,),
                        )
            assert not await r.reference(grant)
            assert (await r.row(grant))[1] == len(r.data)
            assert await r.lifecycle.reconcile() == 1
            assert not path.exists() and (await r.row(grant))[1] == 0

    asyncio.run(scenario())
