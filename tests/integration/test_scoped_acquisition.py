"""Real scope, TLS, PostgreSQL concurrency, protected bytes and process-death boundaries."""

import asyncio
import hashlib
import os
import signal
import socket
import stat
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from psycopg_pool import AsyncConnectionPool
from starlette.testclient import TestClient

from tests.integration.test_acquisition_tls import (
    BODY,
    ORIGIN,
    SECOND,
    URL,
    Certificates,
    SyntheticResolver,
    certificates,
    redirect,
    reply,
    responding,
    serve,
)
from uvibe.bootstrap.api import create_app
from uvibe.config import Settings
from uvibe.features.conversions.application import ProcessingFailed
from uvibe.features.conversions.domain import MediaRequest, Operation
from uvibe.features.conversions.media import require_supported_source
from uvibe.features.media_sources.acquisition import AcquisitionRejected
from uvibe.features.media_sources.coordinator import AcquisitionCoordinator, Receipt
from uvibe.features.media_sources.providers import ProviderPolicy, SourcePolicy
from uvibe.features.media_sources.scoped import AcquisitionGrant, Principal, TransferScope
from uvibe.infrastructure.acquisition import SyntheticHttpsTransfer
from uvibe.infrastructure.database.acquisitions import PostgresAcquisitions
from uvibe.infrastructure.quarantine import LocalQuarantine

pytestmark = pytest.mark.skipif(
    not os.getenv("UVIBE_SCOPED_DSN") or os.getenv("UVIBE_LOCAL_TLS_TESTS") != "1",
    reason="requires disposable PostgreSQL and isolated TLS loopback",
)
_tls_certificates = certificates  # Make the shared disposable CA fixture available.

SOURCES = SourcePolicy((ProviderPolicy("synthetic", frozenset({ORIGIN, SECOND}), "/media/", True),))


@dataclass
class Rig:
    store: PostgresAcquisitions
    quarantine: LocalQuarantine
    certs: Certificates
    principal: Principal
    resolver: SyntheticResolver

    @property
    def coordinator(self):
        return AcquisitionCoordinator(
            self.store,
            self.quarantine,
            SOURCES,
            SyntheticHttpsTransfer(self.resolver, SOURCES, self.certs.ca),
        )

    async def grant(self, *, hosts=(ORIGIN,), maximum=65536, admitted=True, expired=False):
        now = datetime.now(UTC)
        grant = AcquisitionGrant(
            uuid4(),
            self.principal.id,
            ORIGIN,
            "/media/one",
            TransferScope("synthetic", "one", hosts, maximum),
            now - timedelta(minutes=10),
            now + timedelta(minutes=-1 if expired else 10),
        )
        await self.store.register(grant)
        if admitted:
            await self.coordinator.admit(self.principal, grant.acquisition_id, URL)
        return grant

    async def row(self, acquisition_id):
        async with self.store.pool.connection() as conn:
            cursor = await conn.execute(
                """SELECT state, reserved_bytes, token, failure, integrity_failed_at,
                          deletion_started_at, deleted_at
                   FROM uvibe.acquisitions WHERE id = %s""",
                (acquisition_id,),
            )
            row = await cursor.fetchone()
            assert row is not None
            return row

    async def due(self, acquisition_id, *, deletion_retry=False):
        async with self.store.pool.connection() as conn:
            if deletion_retry:
                await conn.execute(
                    """UPDATE uvibe.acquisitions SET cleanup_at = clock_timestamp()
                       WHERE id = %s AND deletion_started_at IS NOT NULL""",
                    (acquisition_id,),
                )
            else:
                await conn.execute(
                    """UPDATE uvibe.acquisitions
                       SET attempt_until = started_at,
                           finished_at = finished_at - interval '2 seconds',
                           expires_at = CASE WHEN expires_at IS NOT NULL
                               THEN clock_timestamp() - interval '1 second' END
                       WHERE id = %s""",
                    (acquisition_id,),
                )

    async def crash_process(self, mode, grant):
        return await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "tests.fixtures.crash_quarantine",
            mode,
            str(self.quarantine.root),
            str(self.certs.ca),
            str(self.principal.id),
            str(grant.acquisition_id),
        )


@asynccontextmanager
async def rig(root: Path, certs: Certificates) -> AsyncIterator[Rig]:
    quarantine = LocalQuarantine(root)
    quarantine.provision()
    async with AsyncConnectionPool(
        os.environ["UVIBE_SCOPED_DSN"], min_size=1, max_size=4, timeout=1.5, open=False
    ) as pool:
        yield Rig(
            PostgresAcquisitions(pool, partial_retention_seconds=0),
            quarantine,
            certs,
            Principal(uuid4()),
            SyntheticResolver(),
        )


def test_verification_topology_and_database_role():
    assert not {"UVIBE_SCOPED_ADMIN_DSN", "UVIBE_SCOPED_PASSWORD", "POSTGRES_PASSWORD"} & (
        os.environ.keys()
    )
    assert (os.geteuid(), os.getegid()) == (10001, 10001)
    assert {name for _, name in socket.if_nameindex()} >= {"lo"}
    routes = Path("/proc/net/route").read_text().splitlines()[1:]
    assert all(route.split()[0] == "lo" for route in routes)
    status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines())
    assert int(status["CapEff"], 16) == 0
    assert int(status["NoNewPrivs"]) == 1
    assert Path("/sys/fs/cgroup/memory.max").read_text().strip() == str(256 * 1024**2)
    assert Path("/sys/fs/cgroup/pids.max").read_text().strip() == "64"
    assert Path("/sys/fs/cgroup/cpu.max").read_text().strip() == "100000 100000"

    dsn = os.environ["UVIBE_SCOPED_DSN"]
    with psycopg.connect(dsn) as conn:
        assert conn.info.host.startswith("/")
        assert conn.execute("""
            SELECT rolsuper, rolcreatedb, rolcreaterole,
                   has_table_privilege('uvibe.acquisitions', 'DELETE,TRUNCATE')
            FROM pg_roles WHERE rolname = current_user
        """).fetchone() == (False, False, False, False)
    for unauthorized in (
        make_conninfo(dsn, user="postgres", password=str(uuid4())),
        make_conninfo(dsn, password=str(uuid4())),
    ):
        with pytest.raises(psycopg.OperationalError, match="password authentication failed"):
            psycopg.connect(unauthorized)


def test_authorized_redirect_seals_exact_bytes_and_remains_private(tmp_path, certificates):
    async def scenario():
        async with rig(tmp_path / "private", certificates) as r:
            c = r.coordinator
            grant = await r.grant(hosts=(ORIGIN, SECOND))
            identifier = grant.acquisition_id
            async with (
                serve(responding(redirect(f"https://{SECOND}/media/one")), certificates.trusted),
                serve(responding(reply()), certificates.trusted, "::1"),
            ):
                results = await asyncio.gather(
                    c.run(r.principal, identifier, URL), c.run(r.principal, identifier, URL)
                )
            assert sorted(results) == [False, True]
            assert r.resolver.calls == [ORIGIN, SECOND]
            sealed = await c.reference(r.principal, identifier)
            assert sealed and sealed.final_origin == f"https://{SECOND}"
            assert (sealed.provider_id, sealed.source_id, sealed.principal_id) == (
                "synthetic",
                "one",
                r.principal.id,
            )
            assert (sealed.size, sealed.sha256) == (len(BODY), hashlib.sha256(BODY).hexdigest())
            path = r.quarantine.root / sealed.object_id.hex / "input"
            assert path.read_bytes() == BODY
            assert stat.S_IMODE(path.stat().st_mode) == 0o400
            assert path.stat().st_nlink == 1
            assert not await c.run(r.principal, identifier, URL)
            assert not await c.reference(Principal(uuid4()), identifier)
            assert len(list(r.quarantine.root.glob("*/"))) == 1
            with pytest.raises(ProcessingFailed):
                require_supported_source(MediaRequest(sealed, Operation.EXTRACT_MP3))
            with TestClient(create_app(Settings(environment="test"))) as client:
                assert client.get(f"/conversions/{identifier}/result").status_code == 404
                assert client.post("/acquisitions").status_code == 404
            await r.store.revoke(identifier)
            assert await c.reference(r.principal, identifier) is None
            assert await c.reconcile() == 1
            assert not path.exists()

    asyncio.run(scenario())


def test_absent_wrong_expired_revoked_and_closed_scope(tmp_path, certificates):
    async def scenario():
        async with rig(tmp_path / "private", certificates) as r:
            c = r.coordinator
            grant = await r.grant(admitted=False)
            identifier = grant.acquisition_id
            for principal, request, url in (
                (r.principal, uuid4(), URL),
                (Principal(uuid4()), identifier, URL),
                (r.principal, identifier, f"https://{ORIGIN}/media/two"),
                (r.principal, identifier, f"https://{SECOND}/media/one"),
            ):
                with pytest.raises(AcquisitionRejected, match="acquisition_scope_denied"):
                    await c.admit(principal, request, url)
            expired = await r.grant(admitted=False, expired=True)
            with pytest.raises(AcquisitionRejected, match="acquisition_admission_denied"):
                await c.admit(r.principal, expired.acquisition_id, URL)
            await r.store.revoke(identifier)
            with pytest.raises(AcquisitionRejected, match="acquisition_admission_denied"):
                await c.admit(r.principal, identifier, URL)
            closed = replace(c, transfer=None)
            with pytest.raises(AcquisitionRejected, match="acquisition_disabled"):
                await closed.admit(r.principal, identifier, URL)
            assert r.resolver.calls == []

    asyncio.run(scenario())


@pytest.mark.parametrize("case", ["redirect", "dns", "size", "truncated"])
def test_transport_rejection_releases_only_after_cleanup(tmp_path, certificates, case):
    async def scenario():
        async with rig(tmp_path / "private", certificates) as r:
            if case == "dns":
                r.resolver.answers[ORIGIN] = (("127.0.0.1", "192.0.2.1"), ())
            payload = {
                "redirect": redirect(f"https://{SECOND}/media/one"),
                "dns": b"",
                "size": reply(),
                "truncated": reply()[:-1],
            }[case]
            grant = await r.grant(maximum=32 if case == "size" else 65536)
            c = r.coordinator
            async with serve(responding(payload), certificates.trusted):
                assert not await c.run(r.principal, grant.acquisition_id, URL)
            assert r.resolver.calls == [ORIGIN]
            row = await r.row(grant.acquisition_id)
            assert row[:2] == ("stopped", 2 * grant.scope.max_bytes)
            assert row[3] == "transfer_rejected"
            assert await c.reconcile() == 1
            assert (await r.row(grant.acquisition_id))[1] == 0
            assert not list(r.quarantine.root.glob("*/"))

    asyncio.run(scenario())


def test_concurrent_admission_and_cancel_before_transfer(tmp_path, certificates):
    async def scenario():
        async with rig(tmp_path / "private", certificates) as r:
            c = r.coordinator
            grants = [await r.grant(admitted=False) for _ in range(12)]
            result = await asyncio.gather(
                *(c.admit(r.principal, grant.acquisition_id, URL) for grant in grants),
                return_exceptions=True,
            )
            pending = [g for g, outcome in zip(grants, result, strict=True) if outcome is None]
            assert len(pending) == 4
            assert all(isinstance(outcome, AcquisitionRejected) for outcome in result if outcome)
            for grant in pending:
                assert not await c.cancel(Principal(uuid4()), grant.acquisition_id)
                assert await c.cancel(r.principal, grant.acquisition_id)
                assert not await c.run(r.principal, grant.acquisition_id, URL)
            assert not r.resolver.calls
            assert sum(await asyncio.gather(c.reconcile(), c.reconcile())) == 4

    asyncio.run(scenario())


def test_cancellation_during_real_transfer_retains_capacity_while_running(tmp_path, certificates):
    async def scenario():
        async with rig(tmp_path / "private", certificates) as r:
            c = r.coordinator
            received = asyncio.Event()
            closed = asyncio.Event()

            async def handler(reader, writer):
                await reader.readuntil(b"\r\n\r\n")
                writer.write(reply()[:-1])
                await writer.drain()
                received.set()
                await reader.read()
                closed.set()

            identifier = (await r.grant()).acquisition_id
            async with serve(handler, certificates.trusted):
                task = asyncio.create_task(c.run(r.principal, identifier, URL))
                await asyncio.wait_for(received.wait(), 5)
                assert await c.cancel(r.principal, identifier)
                assert await c.reconcile() == 0
                assert (await r.row(identifier))[1] == 2 * 65536
                assert not await asyncio.wait_for(task, 5)
                await asyncio.wait_for(closed.wait(), 5)
            assert await c.reference(r.principal, identifier) is None
            assert await c.reconcile() == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("reason", ["cancel", "revoke", "expire", "deadline", "stale"])
def test_current_authority_is_rechecked_after_transfer(tmp_path, certificates, reason):
    class PausedStore(PostgresAcquisitions):
        async def accept(self, grant, token, receipt):
            reached.set()
            await proceed.wait()
            return await super().accept(grant, token, receipt)

    reached = asyncio.Event()
    proceed = asyncio.Event()

    async def scenario():
        async with rig(tmp_path / "private", certificates) as r:
            grant = await r.grant()
            identifier = grant.acquisition_id
            c = replace(r.coordinator, store=PausedStore(r.store.pool, partial_retention_seconds=0))
            async with serve(responding(reply()), certificates.trusted):
                task = asyncio.create_task(c.run(r.principal, identifier, URL))
                await asyncio.wait_for(reached.wait(), 5)
                row = await r.row(identifier)
                try:
                    assert row[0] == "transferring"
                    assert not await r.store.accept(
                        grant, uuid4(), Receipt(f"https://{ORIGIN}", len(BODY), "0" * 64)
                    )
                    if reason in {"cancel", "stale"}:
                        assert await c.cancel(r.principal, identifier)
                    elif reason == "revoke":
                        await r.store.revoke(identifier)
                    elif reason == "expire":
                        async with r.store.pool.connection() as conn:
                            await conn.execute(
                                """UPDATE uvibe.acquisitions SET valid_until = clock_timestamp()
                                   WHERE id = %s""",
                                (identifier,),
                            )
                    else:
                        await r.due(identifier)
                finally:
                    proceed.set()
                assert not await asyncio.wait_for(task, 5)
            assert await c.reference(r.principal, identifier) is None
            assert await c.reconcile() == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("failure", ["missing", "corrupt", "symlink"])
def test_reference_integrity_fails_closed(tmp_path, certificates, failure):
    async def scenario():
        async with rig(tmp_path / "private", certificates) as r:
            c = r.coordinator
            identifier = (await r.grant()).acquisition_id
            async with serve(responding(reply()), certificates.trusted):
                assert await c.run(r.principal, identifier, URL)
            sealed = await c.reference(r.principal, identifier)
            path = r.quarantine.root / sealed.object_id.hex / "input"
            if failure == "corrupt":
                path.chmod(0o600)
                path.write_bytes(b"x" * len(BODY))
                path.chmod(0o400)
            else:
                path.unlink()
            if failure == "symlink":
                unrelated = tmp_path / "unrelated"
                unrelated.write_bytes(BODY)
                path.symlink_to(unrelated)
            assert await c.reference(r.principal, identifier) is None
            assert (await r.row(identifier))[4] is not None
            if failure == "symlink":
                assert await c.reconcile() == 0
                assert (await r.row(identifier))[1] == len(BODY)
                assert unrelated.read_bytes() == BODY
                path.unlink()
                await r.due(identifier, deletion_retry=True)
            assert await c.reconcile() == 1
            assert (await r.row(identifier))[1] == 0

    asyncio.run(scenario())


@pytest.mark.parametrize("mode", ["transfer", "before-commit", "after-commit"])
def test_process_death_and_restart(tmp_path, certificates, mode):
    async def scenario():
        async with rig(tmp_path / "private", certificates) as r:
            c = r.coordinator
            grant = await r.grant()
            identifier = grant.acquisition_id
            requested = asyncio.Event()

            async def handler(reader, writer):
                await reader.readuntil(b"\r\n\r\n")
                writer.write(reply()[:-1])
                await writer.drain()
                requested.set()
                await reader.read()

            responder = handler if mode == "transfer" else responding(reply())
            async with serve(responder, certificates.trusted):
                process = await r.crash_process(mode, grant)
                try:
                    if mode == "transfer":
                        await asyncio.wait_for(requested.wait(), 5)
                        await r.due(identifier)
                        assert await c.reconcile() == 0
                        assert (await r.row(identifier))[1] == 2 * 65536
                        process.kill()
                    assert await asyncio.wait_for(process.wait(), 8) == -signal.SIGKILL
                finally:
                    if process.returncode is None:
                        process.kill()
                        await process.wait()
            if mode == "after-commit":
                assert await c.reference(r.principal, identifier)
                assert await c.reconcile() == 0
                assert not await c.run(r.principal, identifier, URL)
            else:
                assert not await c.reference(r.principal, identifier)
                assert bool(list(r.quarantine.root.glob("*/"))) == (mode == "before-commit")
            await r.due(identifier)
            assert await c.reference(r.principal, identifier) is None
            assert await c.reconcile() == 1
            assert not list(r.quarantine.root.glob("*/"))
            assert (await r.row(identifier))[1] == 0

    asyncio.run(scenario())


def test_crash_during_unlink_preserves_reservation_until_repeat(tmp_path, certificates):
    async def scenario():
        async with rig(tmp_path / "private", certificates) as r:
            c = r.coordinator
            grant = await r.grant()
            identifier = grant.acquisition_id
            async with serve(responding(reply()), certificates.trusted):
                assert await c.run(r.principal, identifier, URL)
            await r.store.revoke(identifier)
            process = await r.crash_process("delete", grant)
            try:
                assert await asyncio.wait_for(process.wait(), 8) == -signal.SIGKILL
            finally:
                if process.returncode is None:
                    process.kill()
                    await process.wait()
            assert await c.reference(r.principal, identifier) is None
            row = await r.row(identifier)
            assert row[1] == len(BODY) and row[5] is not None and row[6] is None
            directory = r.quarantine.root / row[2].hex
            assert directory.is_dir() and not (directory / "input").exists()
            await r.due(identifier, deletion_retry=True)
            assert sum(await asyncio.gather(c.reconcile(), c.reconcile())) == 1
            assert not directory.exists()
            assert (await r.row(identifier))[1] == 0

    asyncio.run(scenario())


def test_admission_respects_aggregate_bytes_including_sealed_inputs(tmp_path, certificates):
    async def scenario():
        async with rig(tmp_path / "private", certificates) as r:
            c = r.coordinator
            retained = []
            async with serve(responding(reply(b"b" * 65536)), certificates.trusted):
                for _ in range(14):
                    grant = await r.grant()
                    assert await c.run(r.principal, grant.acquisition_id, URL)
                    retained.append(grant.acquisition_id)
                candidates = [await r.grant(admitted=False) for _ in range(3)]
                admitted = await asyncio.gather(
                    *(c.admit(r.principal, grant.acquisition_id, URL) for grant in candidates),
                    return_exceptions=True,
                )
                winners = [
                    g for g, result in zip(candidates, admitted, strict=True) if result is None
                ]
                assert len(winners) == 1
                assert all(isinstance(result, AcquisitionRejected) for result in admitted if result)
                assert await c.run(r.principal, winners[0].acquisition_id, URL)
                retained.append(winners[0].acquisition_id)
            for identifier in retained:
                await r.store.revoke(identifier)
            assert await c.reconcile() == 15

    asyncio.run(scenario())


def test_sealed_copy_survives_scratch_mutation_and_other_root_recovery(tmp_path, certificates):
    class MutatingScratch:
        boundary_id = None

        @asynccontextmanager
        async def download(self, url, scope):
            async with transport.download(url, scope) as received:
                yield received
                received.stream.seek(0)
                received.stream.write(b"x" * received.size)

    async def scenario():
        nonlocal transport
        async with rig(tmp_path / "private", certificates) as r:
            transport = r.coordinator.transfer
            c = replace(r.coordinator, transfer=MutatingScratch())
            grant = await r.grant()
            other = LocalQuarantine(tmp_path / "other")
            other.provision()
            wrong_root = replace(r.coordinator, quarantine=other)
            assert not await wrong_root.run(r.principal, grant.acquisition_id, URL)
            async with serve(responding(reply()), certificates.trusted):
                assert await c.run(r.principal, grant.acquisition_id, URL)
            sealed = await c.reference(r.principal, grant.acquisition_id)
            assert sealed
            assert (r.quarantine.root / sealed.object_id.hex / "input").read_bytes() == BODY
            assert await wrong_root.reference(r.principal, grant.acquisition_id) is None
            await r.store.revoke(grant.acquisition_id)
            assert await wrong_root.reconcile() == 0
            assert (await r.row(grant.acquisition_id))[1] == len(BODY)
            assert await c.reconcile() == 1

    transport = None
    asyncio.run(scenario())


def test_resolution_cleanup_keeps_reservation_until_quiescent(tmp_path, certificates):
    class SlowExit(SyntheticResolver):
        async def resolve(self, hostname, *, deadline, max_addresses):
            resolving.set()
            try:
                await asyncio.Future()
            finally:
                cancelled.set()
                await allow_exit.wait()

    async def scenario():
        async with rig(tmp_path / "private", certificates) as r:
            grant = await r.grant()
            c = replace(
                r.coordinator,
                transfer=SyntheticHttpsTransfer(
                    SlowExit(),
                    SOURCES,
                    certificates.ca,
                ),
            )
            task = asyncio.create_task(c.run(r.principal, grant.acquisition_id, URL))
            try:
                await asyncio.wait_for(resolving.wait(), 5)
                assert await c.cancel(r.principal, grant.acquisition_id)
                await asyncio.wait_for(cancelled.wait(), 5)
                assert not task.done()
                assert await c.reconcile() == 0
                assert (await r.row(grant.acquisition_id))[1] == 2 * 65536
            finally:
                allow_exit.set()
            assert not await asyncio.wait_for(task, 5)
            assert await c.reconcile() == 1

    resolving, cancelled, allow_exit = asyncio.Event(), asyncio.Event(), asyncio.Event()
    asyncio.run(scenario())


def test_cancellation_during_real_tls_handshake(tmp_path, certificates):
    async def scenario():
        async with rig(tmp_path / "private", certificates) as r:
            handshake = asyncio.Event()

            async def stall(reader, writer):
                assert await reader.read(1) == b"\x16"
                handshake.set()
                await reader.read()

            grant = await r.grant()
            c = r.coordinator
            async with serve(stall, None):
                task = asyncio.create_task(c.run(r.principal, grant.acquisition_id, URL))
                await asyncio.wait_for(handshake.wait(), 5)
                assert await c.cancel(r.principal, grant.acquisition_id)
                assert not await asyncio.wait_for(task, 5)
            assert await c.reference(r.principal, grant.acquisition_id) is None
            assert await c.reconcile() == 1

    asyncio.run(scenario())
