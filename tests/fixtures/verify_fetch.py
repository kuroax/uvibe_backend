"""Coordinator and adversarial IPC peer for the disposable Fetch integration."""

import asyncio
import hashlib
import os
import signal
import sys
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

from psycopg_pool import AsyncConnectionPool

from tests.fixtures import vimeo_api
from tests.fixtures.fetch_services import BODY, EVENTS, MP4_FIXTURE, WAV
from tests.fixtures.vimeo_download import HOSTS as VIMEO_HOSTS
from tests.fixtures.vimeo_download import IDS as VIMEO_IDS
from tests.fixtures.vimeo_download import SOURCES as VIMEO_SOURCES
from uvibe.features.conversions.application import ProcessingFailed
from uvibe.features.conversions.domain import MediaRequest, Operation
from uvibe.features.conversions.media import require_supported_source
from uvibe.features.media_sources.acquisition import AcquisitionRejected
from uvibe.features.media_sources.coordinator import AcquisitionCoordinator, Receipt
from uvibe.features.media_sources.scoped import AcquisitionGrant, Principal, TransferScope
from uvibe.features.media_sources.vimeo import VIMEO, VimeoGrant
from uvibe.infrastructure.database.acquisitions import PostgresAcquisitions
from uvibe.infrastructure.fetch.client import IsolatedFetchTransfer
from uvibe.infrastructure.fetch.egress import TLS_ADDRESSES, VIMEO_API_ADDRESS, dial
from uvibe.infrastructure.fetch.local import FETCH_SOCKET
from uvibe.infrastructure.fetch.protocol import Request, Result, Status
from uvibe.infrastructure.fetch.resolver import ControlledResolver
from uvibe.infrastructure.fetch.runtime import EVALUATION_SOURCES, SOURCES
from uvibe.infrastructure.quarantine import LocalQuarantine
from uvibe.infrastructure.vimeo import VimeoMetadata, VimeoTransfer

BOUNDARY = UUID(os.environ["UVIBE_FETCH_BOUNDARY_ID"])
ORIGIN = "one.fetch.test"
OTHER = "two.fetch.test"
MEDIA = "body.fetch.test"
CDN = "cdn.fetch.test"
SUCCESS_MODES = {"success", "success-large", "eval-success", "vimeo-success", "vimeo-api-success"}


def check_evaluation_requests(mode: str) -> None:
    expected = {"one"}
    if mode not in {"eval-secondary-denied", "eval-unknown-destination"}:
        expected.add("two")
    if mode in {
        "eval-success",
        "eval-redirect-denied",
        "eval-cross-role-redirect",
        "eval-revoke-media",
        "eval-fetch-kill",
        "eval-coordinator-kill",
    }:
        expected.add("body")
    if mode == "eval-success":
        expected.add("cdn")
    check_requests(expected)


def check_requests(expected: set[str]) -> None:
    for role in ("one", "two", "body", "cdn", "api"):
        marker = EVENTS / f"http-{role}"
        if role in expected:
            assert marker.read_bytes() == b"x", role
        else:
            assert not marker.exists(), role


async def wait_for_file(name: str) -> None:
    async with asyncio.timeout(5):
        while not (EVENTS / name).exists():
            await asyncio.sleep(0.02)


class CrashAfterSeal(PostgresAcquisitions):
    async def accept(self, grant, token, receipt):
        assert await super().accept(grant, token, receipt)
        os.kill(os.getpid(), signal.SIGKILL)


class CrashBeforeSeal(PostgresAcquisitions):
    async def accept(self, grant, token, receipt):
        os.kill(os.getpid(), signal.SIGKILL)


class FixtureVimeoMetadata(VimeoMetadata):
    async def lookup(self, url, grant, authority):
        try:
            return await super().lookup(url, grant, authority)
        except AcquisitionRejected as error:
            code = str(error)
            if code.isascii() and all(char.islower() or char == "_" for char in code):
                print(f"Vimeo metadata rejected {code}", flush=True)
            raise


async def admit(coordinator, store, mode: str) -> None:
    now = datetime.now(UTC)
    principal = Principal(uuid4())
    host = (
        f"{mode}.fetch.test"
        if mode in {"alias", "mixed", "missing", "expired", "wide", "wrong"}
        else ORIGIN
    )
    slow_http = {"revoke", "fetch-kill", "coordinator-kill", "attempt-expiry"}
    source = "slow" if mode in slow_http else "one"
    hosts = (ORIGIN, OTHER) if host == ORIGIN and mode != "redirect-denied" else (host,)
    if mode == "success-large":
        source = "large"
    if mode.startswith("eval-"):
        source = mode
        hosts = (ORIGIN, OTHER, MEDIA, CDN)
        if mode == "eval-secondary-denied":
            hosts = (ORIGIN, MEDIA, CDN)
        elif mode == "eval-redirect-denied":
            hosts = (ORIGIN, OTHER, MEDIA)
    limit = 32 if mode == "oversized" else 65536
    provider = "synthetic"
    path = f"/media/{source}"
    if mode in VIMEO_IDS:
        source = VIMEO_IDS[mode]
        host = VIMEO_HOSTS[0]
        hosts = VIMEO_HOSTS
        path = f"/videos/{source}"
        provider = "vimeo-fixture"
    elif mode in vimeo_api.IDS:
        source, host, hosts = vimeo_api.IDS[mode], vimeo_api.SOURCE_HOST, vimeo_api.HOSTS
        path = f"/{source}"
        provider = VIMEO
    url = f"https://{host}{path}"
    grant = AcquisitionGrant(
        uuid4(),
        principal.id,
        host,
        path,
        TransferScope(provider, source, hosts, limit),
        now,
        now + timedelta(minutes=5),
    )
    await store.register(grant)
    if mode in {"success", "vimeo-success", "vimeo-api-success"}:
        try:
            await coordinator.admit(Principal(uuid4()), grant.acquisition_id, url)
            raise AssertionError("unauthorized principal admitted")
        except AcquisitionRejected:
            pass
    await coordinator.admit(principal, grant.acquisition_id, url)
    assert (await row(store))[2:4] == (2 * limit, limit)


async def vimeo_transfer(
    fetch: IsolatedFetchTransfer, grant: AcquisitionGrant, mode: str
) -> VimeoTransfer:
    metadata = FixtureVimeoMetadata(
        ControlledResolver(),
        dial,
        lambda records: tuple(records) == (str(VIMEO_API_ADDRESS),),
        ca_file=Path("/run/uvibe-trust/ca.pem"),
        api_hostname=vimeo_api.API_HOST,
    )
    permitted = replace(grant, principal_id=uuid4()) if mode == "vimeo-api-grant-denied" else grant
    authority = VimeoGrant(permitted, vimeo_api.OWNER, vimeo_api.policy(grant.scope.source_id))
    if mode == "vimeo-api-success":
        try:
            await metadata.lookup(f"https://{vimeo_api.API_HOST}/me/videos", grant, authority)
        except AcquisitionRejected as exc:
            assert str(exc) == "vimeo_grant_denied"
        else:
            raise AssertionError("arbitrary metadata endpoint accepted")
        for address in TLS_ADDRESSES:
            try:
                await dial(address, 443)
            except AcquisitionRejected:
                continue
            raise AssertionError("metadata UID acquired media egress")
    return VimeoTransfer(authority, metadata, fetch)


async def acquisition(mode: str, phase: str) -> None:
    quarantine = LocalQuarantine(Path("/trusted/private"))
    # Every phase mounts the same inode and therefore the same lock and boundary ID.
    if not quarantine.root.exists():
        quarantine.provision()
    async with AsyncConnectionPool(os.environ["UVIBE_SCOPED_DSN"], open=False) as pool:
        crashes = {"crash-after-seal": CrashAfterSeal, "crash-before-seal": CrashBeforeSeal}
        store_type = (
            crashes.get(mode, PostgresAcquisitions) if phase == "attempt" else PostgresAcquisitions
        )
        store = store_type(pool, partial_retention_seconds=0)
        sources = EVALUATION_SOURCES if mode.startswith("eval-") else SOURCES
        if mode in VIMEO_IDS:
            sources = VIMEO_SOURCES
        elif mode in vimeo_api.IDS:
            sources = vimeo_api.SOURCES
        fetch = IsolatedFetchTransfer(sources, BOUNDARY)
        coordinator = AcquisitionCoordinator(store, quarantine, sources, fetch)
        if phase == "admit":
            await admit(coordinator, store, mode)
            return
        if phase != "attempt":
            await reconcile(coordinator, store, phase, mode)
            return

        identifier, state, _, _, _ = await row(store)
        assert state == "pending"
        grant = await store.grant(identifier)
        assert grant is not None
        principal = Principal(grant.principal_id)
        url = f"https://{grant.original_host}{grant.original_path}"
        if mode in vimeo_api.IDS:
            coordinator = replace(coordinator, transfer=await vimeo_transfer(fetch, grant, mode))
        if mode == "success":
            wrong_generation = AcquisitionCoordinator(
                store, quarantine, SOURCES, IsolatedFetchTransfer(SOURCES, uuid4())
            )
            assert not await wrong_generation.run(principal, grant.acquisition_id, url)
        task = asyncio.create_task(coordinator.run(principal, grant.acquisition_id, url))
        if mode in {"revoke", "eval-revoke-metadata", "eval-revoke-media", "vimeo-api-revoke"}:
            await wait_for_file("http-started")
            await store.revoke(grant.acquisition_id)
            await wait_for_file("http-closed")
        elif mode == "cancel-ipc":
            await wait_for_file("ipc-started")
            assert await coordinator.cancel(principal, grant.acquisition_id)
            await wait_for_file("ipc-closed")
        elif mode == "vimeo-api-cancel":
            await wait_for_file("http-started")
            assert await coordinator.cancel(principal, grant.acquisition_id)
            await wait_for_file("http-closed")
        elif mode == "vimeo-api-watchdog":
            await wait_for_file("watchdog-stopped")
            assert await coordinator.cancel(principal, grant.acquisition_id)
        elif mode in {"cancel-dns", "cancel-tls", "cancel-connect"}:
            await wait_for_file("network-connected")
            assert await coordinator.cancel(principal, grant.acquisition_id)
        elif mode == "eval-parser-stall":
            await wait_for_file("parser-stalled")
            assert await coordinator.cancel(principal, grant.acquisition_id)
        elif mode == "eval-parser-revoked":
            await wait_for_file("parser-stalled")
            await store.revoke(grant.acquisition_id)
        elif mode == "attempt-expiry":
            await wait_for_file("http-started")
            async with pool.connection() as conn:
                await conn.execute(
                    "UPDATE uvibe.acquisitions SET attempt_until = clock_timestamp() WHERE id = %s",
                    (grant.acquisition_id,),
                )
            await wait_for_file("http-closed")
        accepted = await task
        if accepted != (mode in SUCCESS_MODES) and mode in vimeo_api.IDS:
            async with pool.connection() as conn:
                record = await conn.execute(
                    "SELECT state, failure FROM uvibe.acquisitions WHERE id = %s",
                    (identifier,),
                )
                state = await record.fetchone()
            roles = [role for role in ("api", "body", "cdn") if (EVENTS / f"http-{role}").exists()]
            print(f"Vimeo fixture outcome={state} roles={roles}", flush=True)
        assert accepted == (mode in SUCCESS_MODES)
        if accepted:
            sealed = await coordinator.reference(principal, grant.acquisition_id)
            assert sealed is not None
            final = {
                "success": OTHER,
                "eval-success": CDN,
                "vimeo-success": CDN,
                "vimeo-api-success": CDN,
            }.get(mode, ORIGIN)
            body = WAV if mode == "eval-success" else BODY
            if mode == "vimeo-success":
                body = MP4_FIXTURE.read_bytes()
                assert sealed.provider_id == "vimeo-fixture" and sealed.source_id == VIMEO_IDS[mode]
                print(f"Vimeo synthetic size={len(body)} sha256={hashlib.sha256(body).hexdigest()}")
            elif mode == "vimeo-api-success":
                body = MP4_FIXTURE.read_bytes()
                assert sealed.provider_id == VIMEO and sealed.source_id == vimeo_api.IDS[mode]
                digest = hashlib.sha256(body).hexdigest()
                print(f"Vimeo official fixture size={len(body)} sha256={digest}")
            assert sealed.final_origin == f"https://{final}"
            assert (sealed.size, sealed.sha256) == (len(body), hashlib.sha256(body).hexdigest())
            path = quarantine.root / sealed.object_id.hex / "input"
            assert path.read_bytes() == body
            assert path.stat().st_mode & 0o777 == 0o400
            assert not await coordinator.run(principal, grant.acquisition_id, url)
            assert await coordinator.reference(Principal(uuid4()), grant.acquisition_id) is None
            try:
                require_supported_source(MediaRequest(sealed, Operation.EXTRACT_MP3))
                raise AssertionError("acquired bytes eligible for execution")
            except ProcessingFailed:
                pass
        else:
            assert await coordinator.reference(principal, grant.acquisition_id) is None
            _, _, _, _, token = await row(store)
            assert not await store.accept(
                grant,
                token,
                Receipt(f"https://{grant.original_host}", 1, hashlib.sha256(b"x").hexdigest()),
            )


async def row(store: PostgresAcquisitions):
    async with store.pool.connection() as conn:
        cursor = await conn.execute(
            """SELECT id, state, reserved_bytes, fetch_reserved_bytes, token
               FROM uvibe.acquisitions WHERE fetch_boundary_id = %s""",
            (BOUNDARY,),
        )
        record = await cursor.fetchone()
    assert record is not None
    return record


async def reconcile(coordinator, store, phase: str, mode: str) -> None:
    identifier, state, reserved, remote, token = await row(store)
    if phase == "uncertain":
        if mode.startswith("eval-"):
            check_evaluation_requests(mode)
        if mode in VIMEO_IDS:
            expected = {"one"}
            if mode == "vimeo-redirect-denied":
                expected.add("body")
            elif mode in {"vimeo-success", "vimeo-media-limit"}:
                expected.update({"body", "cdn"})
            check_requests(expected)
        elif mode in vimeo_api.IDS:
            expected = set() if mode in vimeo_api.NO_REQUEST else {"api"}
            if mode in vimeo_api.MEDIA_MODES:
                expected.add("body")
            if mode in vimeo_api.CDN_MODES:
                expected.add("cdn")
            check_requests(expected)
        if mode in {"vimeo-success", "vimeo-api-success"}:
            assert not await store.confirm_fetch_exit(uuid4())
        assert state == {
            "success": "sealed",
            "success-large": "sealed",
            "eval-success": "sealed",
            "vimeo-success": "sealed",
            "vimeo-api-success": "sealed",
            "crash-after-seal": "sealed",
            "crash-before-seal": "transferring",
            "coordinator-kill": "transferring",
            "eval-coordinator-kill": "transferring",
        }.get(mode, "stopped")
        if state == "sealed":
            await store.revoke(identifier)
        assert reserved > 0 and remote > 0 and token is not None
        if mode in {"crash-before-seal", "crash-after-seal"}:
            assert (coordinator.quarantine.root / token.hex / "input").read_bytes() == BODY
        assert await coordinator.reconcile() == 0
        assert (await row(store))[2:4] == (reserved, remote)
    elif phase == "exited":
        assert await store.confirm_fetch_exit(BOUNDARY)
        assert await coordinator.reconcile() == 1
        assert (await row(store))[2:4] == (0, 0)
        assert not (coordinator.quarantine.root / token.hex).exists()
        assert await coordinator.reconcile() == 0


async def counterfeit(mode: str) -> None:
    async def handle(reader, writer):
        request = await Request.read(reader)
        header = Result(Status.OK, 5, request.url).encode(request)
        if mode == "forged":
            header = Result(Status.OK, 5, request.url).encode(
                Request(
                    uuid4(),
                    BOUNDARY,
                    request.url,
                    request.hosts,
                    request.max_bytes,
                    request.deadline_ms,
                )
            )
        if mode == "bad-frame":
            writer.write(b"\xff\xff")
        elif mode == "bad-size":
            writer.write(Result(Status.OK, 65537, request.url).encode(request))
        elif mode == "partial":
            writer.write(header + b"abc")
        elif mode == "trailing":
            writer.write(header + b"abcdef")
        elif mode in {"cancel-ipc", "lost-eof"}:
            writer.write(header + (b"a" if mode == "cancel-ipc" else b"abcde"))
            await writer.drain()
            (EVENTS / "ipc-started").touch()
            assert await reader.read() == b""
            (EVENTS / "ipc-closed").touch()
        else:
            writer.write(header + b"abcde")
        writer.close()
        await writer.wait_closed()
        done.set()

    done = asyncio.Event()
    async with await asyncio.start_unix_server(handle, FETCH_SOCKET):
        FETCH_SOCKET.chmod(0o660)
        await asyncio.wait_for(done.wait(), 15)


if __name__ == "__main__":
    phase, mode = sys.argv[1:]
    asyncio.run(counterfeit(mode) if phase == "counterfeit" else acquisition(mode, phase))
