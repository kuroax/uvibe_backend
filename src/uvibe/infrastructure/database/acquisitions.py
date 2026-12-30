"""PostgreSQL acquisition ledger. All deadlines and transitions use the database clock."""

from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from psycopg import AsyncConnection
from psycopg.rows import class_row
from psycopg_pool import AsyncConnectionPool

from uvibe.features.media_sources.coordinator import Receipt
from uvibe.features.media_sources.owned import (
    ExportMechanism,
    ImportedBytes,
    ImportGrant,
    LocalExportReceipt,
)
from uvibe.features.media_sources.pilot_attempt import YOUTUBE_WEBM_HANDOFF_SECONDS
from uvibe.features.media_sources.scoped import (
    AcquisitionGrant,
    Principal,
    SealedInput,
    TransferScope,
)
from uvibe.features.media_sources.synthetic import SYNTHETIC_PROVIDER
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.features.media_sources.youtube_pilot import PilotNetworkGrant
from uvibe.pilot_media import PilotProcessingProfile

# Serialized admission, independent of the output artifact budget.
_ADMISSION_LOCK = 8391045576241005
_MAX_RESERVED_BYTES = 1024 * 1024
_YOUTUBE_RESERVED_BYTES = 8 * 1024 * 1024
_MAX_RESERVED = 128
_MAX_OUTSTANDING = 4
_BATCH = 16
_SEAL_COLUMNS = """
    id AS acquisition_id, principal_id, provider_id, source_id, final_origin,
    received_bytes AS size, sha256, object_id, finished_at AS sealed_at,
    expires_at, valid_until AS authorization_until, export_mechanism,
    COALESCE(review_id, network_review_id) AS review_id
"""
_PILOT_COLUMNS = """
    a.id, a.principal_id, a.source_id, a.network_review_id, a.destination_hosts,
    a.max_bytes, a.valid_from, a.valid_until, a.processing_profile, a.discover_cdn
"""
_AUTHORIZED = """
    revoked_at IS NULL AND valid_from <= clock_timestamp() AND valid_until > clock_timestamp()
"""
_REFERENCE_AVAILABLE = """
    state = 'sealed' AND integrity_failed_at IS NULL AND deletion_started_at IS NULL
    AND expires_at > clock_timestamp()
"""
_LIVE_ATTEMPT = """
    FROM uvibe.jobs j JOIN uvibe.attempts t
      ON (j.id, j.generation) = (t.job_id, t.generation)
    WHERE j.acquisition_id = acquisitions.id AND j.state = 'running'
      AND j.next_check_at > clock_timestamp() AND t.outcome IS NULL
"""
_PILOT_ACTIVE = f"EXISTS (SELECT 1 {_LIVE_ATTEMPT} AND t.token = acquisitions.conversion_token)"
type Grant = AcquisitionGrant | ImportGrant | PilotNetworkGrant


def _pilot_grant(row: tuple[Any, ...]) -> PilotNetworkGrant:
    return PilotNetworkGrant(
        row[0],
        row[1],
        YouTubeVideo(row[2]),
        row[3],
        tuple(row[4]),
        row[5],
        row[6],
        row[7],
        PilotProcessingProfile(row[8]) if row[8] is not None else None,
        row[9],
    )


@dataclass(frozen=True, slots=True)
class PostgresAcquisitions:
    pool: AsyncConnectionPool
    sealed_retention_seconds: int = 3600
    partial_retention_seconds: int = 60

    def __post_init__(self) -> None:
        if (
            not 1 <= self.sealed_retention_seconds <= 86400
            or not 0 <= self.partial_retention_seconds <= 3600
        ):
            raise ValueError("invalid quarantine retention")

    async def register(self, grant: AcquisitionGrant) -> None:
        """Provision trusted synthetic authority. No runtime or client route calls this."""
        if (
            grant.scope.provider_id != SYNTHETIC_PROVIDER
            or grant.valid_from.utcoffset() is None
            or grant.valid_until.utcoffset() is None
            or any(not host.endswith(".test") for host in grant.scope.destination_hosts)
        ):
            raise ValueError("invalid synthetic grant")
        async with self.pool.connection() as conn:
            await conn.execute(
                """INSERT INTO uvibe.acquisitions (
                    id, principal_id, provider_id, source_id, original_host, original_path,
                    destination_hosts, operation, max_bytes, valid_from, valid_until
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                (
                    grant.acquisition_id,
                    grant.principal_id,
                    grant.scope.provider_id,
                    grant.scope.source_id,
                    grant.original_host,
                    grant.original_path,
                    list(grant.scope.destination_hosts),
                    grant.operation,
                    grant.scope.max_bytes,
                    grant.valid_from,
                    grant.valid_until,
                ),
            )

    async def grant(self, acquisition_id: UUID) -> AcquisitionGrant | None:
        async with self.pool.connection() as conn:
            result = await conn.execute(
                """SELECT id, principal_id, original_host, original_path, provider_id, source_id,
                          destination_hosts, max_bytes, valid_from, valid_until
                   FROM uvibe.acquisitions WHERE id = %s AND provider_id = %s
                     AND export_mechanism IS NULL AND network_review_id IS NULL""",
                (acquisition_id, SYNTHETIC_PROVIDER),
            )
            row = await result.fetchone()
        if row is None:
            return None
        return AcquisitionGrant(
            row[0],
            row[1],
            row[2],
            row[3],
            TransferScope(row[4], row[5], tuple(row[6]), row[7]),
            row[8],
            row[9],
        )

    async def register_import(self, grant: ImportGrant) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                """INSERT INTO uvibe.acquisitions (
                       id, principal_id, provider_id, source_id, destination_hosts, operation,
                       max_bytes, valid_from, valid_until, export_mechanism, review_id,
                       expected_bytes, expected_sha256
                   ) VALUES (%s, %s, 'youtube', %s, '{}', 'quarantine', %s, %s, %s,
                             %s, %s, %s, %s)""",
                (
                    grant.acquisition_id,
                    grant.principal_id,
                    grant.video.video_id,
                    grant.max_bytes,
                    grant.valid_from,
                    grant.valid_until,
                    grant.evidence.mechanism.value,
                    grant.evidence.review_id,
                    grant.evidence.expected_size,
                    grant.evidence.expected_sha256,
                ),
            )

    async def import_grant(self, acquisition_id: UUID) -> ImportGrant | None:
        async with self.pool.connection() as conn:
            result = await conn.execute(
                """SELECT principal_id, source_id, export_mechanism, review_id, expected_bytes,
                          expected_sha256, max_bytes, valid_from, valid_until
                   FROM uvibe.acquisitions WHERE id = %s AND export_mechanism IS NOT NULL""",
                (acquisition_id,),
            )
            row = await result.fetchone()
        if row is None:
            return None
        return ImportGrant(
            acquisition_id,
            row[0],
            YouTubeVideo(row[1]),
            LocalExportReceipt(ExportMechanism(row[2]), row[3], row[4], row[5]),
            row[6],
            row[7],
            row[8],
        )

    async def register_pilot(self, grant: PilotNetworkGrant) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                """INSERT INTO uvibe.acquisitions (
                       id, principal_id, provider_id, source_id, destination_hosts, operation,
                       max_bytes, valid_from, valid_until, network_review_id, processing_profile,
                       discover_cdn
                   ) VALUES (%s, %s, 'youtube', %s, %s, 'quarantine', %s, %s, %s, %s, %s, %s)""",
                (
                    grant.acquisition_id,
                    grant.principal_id,
                    grant.video.video_id,
                    list(grant.destination_hosts),
                    grant.max_bytes,
                    grant.valid_from,
                    grant.valid_until,
                    grant.review_id,
                    grant.processing_profile.value
                    if grant.processing_profile is not None
                    else None,
                    grant.discover_cdn,
                ),
            )

    async def pilot_grant(self, acquisition_id: UUID) -> PilotNetworkGrant | None:
        async with self.pool.connection() as conn:
            result = await conn.execute(
                f"""SELECT {_PILOT_COLUMNS} FROM uvibe.acquisitions a
                    WHERE a.id = %s AND a.network_review_id IS NOT NULL
                      AND {_AUTHORIZED}""",  # noqa: S608
                (acquisition_id,),
            )
            row = await result.fetchone()
        return _pilot_grant(row) if row is not None else None

    @staticmethod
    async def youtube_policy_acquisition(
        conn: AsyncConnection[Any], principal: Principal, video: YouTubeVideo, existing: UUID | None
    ) -> UUID | None:
        result = await conn.execute(
            "SELECT uvibe.youtube_policy_acquisition(%s, %s, %s, %s)",
            (
                principal.id,
                video.video_id,
                existing,
                PilotProcessingProfile.YOUTUBE_WEBM.limits.input_bytes,
            ),
        )
        row = await result.fetchone()
        return row[0] if row is not None else None

    @staticmethod
    async def live_pilot_grants(
        conn: AsyncConnection[Any], principal: Principal, video: YouTubeVideo, key: str
    ) -> list[PilotNetworkGrant]:
        # Under the conversion admission lock, prefer the grant already bound to this key.
        # Consider unused grants next and let job admission reject any other reuse.
        result = await conn.execute(
            f"""SELECT {_PILOT_COLUMNS} FROM uvibe.acquisitions a
                LEFT JOIN uvibe.jobs j ON j.acquisition_id = a.id
                WHERE a.principal_id = %s AND a.source_id = %s AND a.provider_id = 'youtube'
                  AND a.network_review_id IS NOT NULL AND a.processing_profile = %s
                  AND (a.state = 'granted' OR j.id IS NOT NULL) AND {_AUTHORIZED}
                ORDER BY CASE WHEN j.idempotency_key = %s THEN 0
                              WHEN j.id IS NULL THEN 1 ELSE 2 END,
                         a.valid_until, a.id""",  # noqa: S608
            (principal.id, video.video_id, PilotProcessingProfile.LOCAL_WEBM_4S.value, key),
        )
        return [_pilot_grant(row) for row in await result.fetchall()]

    async def pilot_denial(self, acquisition_id: UUID, principal: Principal) -> str | None:
        async with self.pool.connection() as conn:
            result = await conn.execute(
                """SELECT CASE
                       WHEN revoked_at IS NOT NULL THEN 'authorization_revoked'
                       WHEN valid_until <= clock_timestamp() THEN 'authorization_expired'
                   END
                   FROM uvibe.acquisitions
                   WHERE id = %s AND principal_id = %s AND network_review_id IS NOT NULL""",
                (acquisition_id, principal.id),
            )
            row = await result.fetchone()
        return str(row[0]) if row is not None and row[0] is not None else None

    async def confirm_local_producer_idle(
        self,
        boundary_id: UUID,
        profile: PilotProcessingProfile = PilotProcessingProfile.LOCAL_WEBM_4S,
    ) -> None:
        """The exclusive local Worker has joined the producer's idle barrier."""
        async with self.pool.connection() as conn:
            await conn.execute(
                """UPDATE uvibe.acquisitions
                   SET fetch_exited_at = clock_timestamp(), fetch_reserved_bytes = 0
                   WHERE boundary_id = %s AND processing_profile = %s
                     AND fetch_reserved_bytes > 0 AND fetch_exited_at IS NULL""",
                (boundary_id, profile.value),
            )

    async def admit(
        self,
        grant: Grant,
        boundary_id: UUID,
        *,
        fetch_boundary_id: UUID | None = None,
        conversion_token: UUID | None = None,
    ) -> bool:
        local = isinstance(grant, ImportGrant)
        pilot = isinstance(grant, PilotNetworkGrant)
        if (
            (local and fetch_boundary_id is not None)
            or (pilot and fetch_boundary_id is None)
            or pilot != (conversion_token is not None)
        ):
            return False
        max_bytes = (
            grant.scope.max_bytes if isinstance(grant, AcquisitionGrant) else grant.max_bytes
        )
        reserved_bytes = max_bytes * (1 if local else 2)
        fetch_bytes = max_bytes if fetch_boundary_id is not None else 0
        profile = grant.processing_profile if isinstance(grant, PilotNetworkGrant) else None
        reservation_limit = _MAX_RESERVED_BYTES
        if profile == PilotProcessingProfile.SYNTHETIC_WEBM_285S:
            reservation_limit = profile.limits.acquisition_reservation_bytes
        elif profile == PilotProcessingProfile.YOUTUBE_WEBM:
            reservation_limit = _YOUTUBE_RESERVED_BYTES
        attempt_authorized = (
            f"EXISTS (SELECT 1 {_LIVE_ATTEMPT} AND t.token = %s)" if pilot else "%s::uuid IS NULL"
        )
        async with self.pool.connection() as conn:
            await conn.execute("SELECT pg_advisory_xact_lock(%s)", (_ADMISSION_LOCK,))
            result = await conn.execute(
                """SELECT COALESCE(sum(reserved_bytes + fetch_reserved_bytes), 0), count(*),
                          count(*) FILTER (WHERE state <> 'sealed' OR fetch_reserved_bytes > 0)
                   FROM uvibe.acquisitions WHERE reserved_bytes > 0"""
            )
            usage = await result.fetchone()
            if usage is None or (
                usage[0] + reserved_bytes + fetch_bytes > reservation_limit
                or usage[1] >= _MAX_RESERVED
                or usage[2] >= _MAX_OUTSTANDING
            ):
                return False
            update = await conn.execute(
                f"""UPDATE uvibe.acquisitions
                    SET state = 'pending', boundary_id = %s, admitted_at = clock_timestamp(),
                        reserved_bytes = %s, fetch_boundary_id = %s, conversion_token = %s,
                        fetch_reserved_bytes = CASE WHEN %s::uuid IS NULL THEN 0 ELSE max_bytes END
                    WHERE id = %s AND principal_id = %s AND state = 'granted' AND {_AUTHORIZED}
                      AND (export_mechanism IS NOT NULL) = %s AND max_bytes = %s
                      AND (network_review_id IS NOT NULL) = %s AND discover_cdn = %s
                      AND (network_review_id IS NULL OR
                           (network_review_id = %s AND source_id = %s))
                      AND processing_profile IS NOT DISTINCT FROM %s
                      AND {attempt_authorized}
                      AND NOT EXISTS (SELECT 1 FROM uvibe.acquisitions WHERE fetch_boundary_id = %s)
                """,  # noqa: S608
                (
                    boundary_id,
                    reserved_bytes,
                    fetch_boundary_id,
                    conversion_token,
                    fetch_boundary_id,
                    grant.acquisition_id,
                    grant.principal_id,
                    local,
                    max_bytes,
                    pilot,
                    isinstance(grant, PilotNetworkGrant) and grant.discover_cdn,
                    grant.review_id if isinstance(grant, PilotNetworkGrant) else None,
                    grant.video.video_id if isinstance(grant, PilotNetworkGrant) else None,
                    profile.value if profile is not None else None,
                    conversion_token,
                    fetch_boundary_id,
                ),
            )
            return update.rowcount == 1

    async def claim(
        self,
        grant: Grant,
        boundary_id: UUID,
        *,
        fetch_boundary_id: UUID | None = None,
        conversion_token: UUID | None = None,
    ) -> UUID | None:
        token = uuid4()
        pilot = isinstance(grant, PilotNetworkGrant)
        profile = grant.processing_profile if isinstance(grant, PilotNetworkGrant) else None
        attempt_authorized = _PILOT_ACTIVE if pilot else "true"
        # Keep database authority through receipt validation and the final ledger update.
        attempt_seconds = (
            YOUTUBE_WEBM_HANDOFF_SECONDS + 3
            if profile is PilotProcessingProfile.YOUTUBE_WEBM
            else 20
        )
        async with self.pool.connection() as conn:
            update = await conn.execute(
                f"""UPDATE uvibe.acquisitions
                    SET state = 'transferring', token = %s, started_at = clock_timestamp(),
                        attempt_until = clock_timestamp() + make_interval(secs => %s)
                    WHERE id = %s AND principal_id = %s AND boundary_id = %s
                      AND state = 'pending' AND {_AUTHORIZED}
                      AND (export_mechanism IS NOT NULL) = %s
                      AND (network_review_id IS NOT NULL) = %s AND discover_cdn = %s
                      AND {attempt_authorized}
                      AND (network_review_id IS NULL OR
                           (network_review_id = %s AND source_id = %s AND max_bytes = %s))
                      AND processing_profile IS NOT DISTINCT FROM %s
                      AND conversion_token IS NOT DISTINCT FROM %s::uuid
                      AND fetch_boundary_id IS NOT DISTINCT FROM %s::uuid
                      AND fetch_exited_at IS NULL
                      AND admitted_at + interval '60 seconds' > clock_timestamp()
                """,  # noqa: S608
                (
                    token,
                    attempt_seconds,
                    grant.acquisition_id,
                    grant.principal_id,
                    boundary_id,
                    isinstance(grant, ImportGrant),
                    pilot,
                    isinstance(grant, PilotNetworkGrant) and grant.discover_cdn,
                    grant.review_id if isinstance(grant, PilotNetworkGrant) else None,
                    grant.video.video_id if isinstance(grant, PilotNetworkGrant) else None,
                    grant.max_bytes if isinstance(grant, PilotNetworkGrant) else None,
                    profile.value if profile is not None else None,
                    conversion_token,
                    fetch_boundary_id,
                ),
            )
            return token if update.rowcount == 1 else None

    async def confirm_fetch_exit(self, fetch_boundary_id: UUID) -> bool:
        """Record trusted operator evidence of termination for a non-restartable generation."""
        async with self.pool.connection() as conn:
            update = await conn.execute(
                """UPDATE uvibe.acquisitions
                   SET fetch_exited_at = COALESCE(fetch_exited_at, clock_timestamp()),
                       fetch_reserved_bytes = 0
                   WHERE fetch_boundary_id = %s""",
                (fetch_boundary_id,),
            )
            return update.rowcount == 1

    async def active(self, acquisition_id: UUID, token: UUID, *, pilot: bool = False) -> bool:
        attempt_authorized = _PILOT_ACTIVE if pilot else "true"
        async with self.pool.connection() as conn:
            cursor = await conn.execute(
                f"""SELECT 1 FROM uvibe.acquisitions
                    WHERE id = %s AND token = %s AND state = 'transferring'
                      AND attempt_until > clock_timestamp() AND {_AUTHORIZED}
                      AND (network_review_id IS NOT NULL) = %s AND {attempt_authorized}
                """,  # noqa: S608
                (acquisition_id, token, pilot),
            )
            return await cursor.fetchone() is not None

    async def accept(
        self, grant: AcquisitionGrant | PilotNetworkGrant, token: UUID, receipt: Receipt
    ) -> bool:
        if isinstance(grant, PilotNetworkGrant) and not grant.permits_origin(
            receipt.final_origin, receipt.resource_sha256
        ):
            return False
        return await self._accept(
            grant,
            token,
            receipt.size,
            receipt.sha256,
            receipt.final_origin,
            receipt.resource_sha256,
        )

    async def accept_import(self, grant: ImportGrant, token: UUID, received: ImportedBytes) -> bool:
        return await self._accept(grant, token, received.size, received.sha256, None)

    async def _accept(
        self,
        grant: Grant,
        token: UUID,
        size: int,
        sha256: str,
        final_origin: str | None,
        resource_sha256: str | None = None,
    ) -> bool:
        local = isinstance(grant, ImportGrant)
        pilot = isinstance(grant, PilotNetworkGrant)
        profile = grant.processing_profile if isinstance(grant, PilotNetworkGrant) else None
        attempt_authorized = _PILOT_ACTIVE if pilot else "true"
        async with self.pool.connection() as conn:
            if pilot:
                # Serialize the seal with cancellation, recovery, and publication.
                await conn.execute(
                    "SELECT id FROM uvibe.jobs WHERE acquisition_id = %s FOR UPDATE",
                    (grant.acquisition_id,),
                )
            if local or pilot:
                # Evaluate the deadline after any wait for a concurrent row owner.
                await conn.execute(
                    "SELECT id FROM uvibe.acquisitions WHERE id = %s FOR UPDATE",
                    (grant.acquisition_id,),
                )
            result = await conn.execute(
                f"""UPDATE uvibe.acquisitions
                    SET state = 'sealed', object_id = token, final_origin = %s,
                        received_bytes = %s, sha256 = %s, resource_sha256 = %s,
                        finished_at = clock_timestamp(),
                        expires_at = clock_timestamp() + make_interval(secs => %s),
                        check_at = clock_timestamp(), reserved_bytes = %s
                    WHERE id = %s AND principal_id = %s AND token = %s AND state = 'transferring'
                      AND attempt_until > clock_timestamp() AND {_AUTHORIZED}
                      AND %s BETWEEN 1 AND max_bytes
                      AND (export_mechanism IS NOT NULL) = %s
                      AND (network_review_id IS NOT NULL) = %s AND discover_cdn = %s
                      AND processing_profile IS NOT DISTINCT FROM %s
                      AND (network_review_id IS NULL OR (
                          network_review_id = %s AND fetch_exited_at IS NOT NULL
                          AND source_id = %s AND max_bytes = %s
                          AND {attempt_authorized}
                      ))
                      AND ((export_mechanism IS NOT NULL AND source_id = %s AND review_id = %s
                            AND expected_bytes = %s AND expected_sha256 = %s)
                           OR (discover_cdn AND %s::text IS NOT NULL)
                           OR EXISTS (SELECT 1 FROM unnest(destination_hosts) AS host
                                      WHERE %s = 'https://' || host))
                """,  # noqa: S608
                (
                    final_origin,
                    size,
                    sha256,
                    resource_sha256,
                    self.sealed_retention_seconds,
                    size,
                    grant.acquisition_id,
                    grant.principal_id,
                    token,
                    size,
                    local,
                    pilot,
                    isinstance(grant, PilotNetworkGrant) and grant.discover_cdn,
                    profile.value if profile is not None else None,
                    grant.review_id if isinstance(grant, PilotNetworkGrant) else None,
                    grant.video.video_id if isinstance(grant, PilotNetworkGrant) else None,
                    grant.max_bytes if isinstance(grant, PilotNetworkGrant) else None,
                    grant.video.video_id if isinstance(grant, ImportGrant) else None,
                    grant.evidence.review_id if isinstance(grant, ImportGrant) else None,
                    size,
                    sha256,
                    resource_sha256,
                    final_origin,
                ),
            )
            return result.rowcount == 1

    async def fail(self, acquisition_id: UUID, token: UUID, reason: str) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                """UPDATE uvibe.acquisitions SET state = 'stopped', finished_at = clock_timestamp(),
                       failure = CASE WHEN revoked_at IS NOT NULL THEN 'authorization_revoked'
                           WHEN valid_until <= clock_timestamp() THEN 'authorization_expired'
                           WHEN attempt_until <= clock_timestamp() THEN 'attempt_expired'
                           ELSE %s END,
                       cleanup_at = clock_timestamp() + make_interval(secs => %s)
                   WHERE id = %s AND token = %s AND state = 'transferring'""",
                (reason, self.partial_retention_seconds, acquisition_id, token),
            )

    async def cancel(self, acquisition_id: UUID, principal: Principal) -> bool:
        async with self.pool.connection() as conn:
            result = await conn.execute(
                """UPDATE uvibe.acquisitions
                   SET state = 'stopped', finished_at = clock_timestamp(), failure = 'cancelled',
                       cleanup_at = clock_timestamp() + make_interval(secs => %s)
                   WHERE id = %s AND principal_id = %s AND state IN ('pending', 'transferring')""",
                (self.partial_retention_seconds, acquisition_id, principal.id),
            )
            return result.rowcount == 1

    async def revoke(self, acquisition_id: UUID) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                """UPDATE uvibe.acquisitions SET revoked_at = clock_timestamp()
                   WHERE id = %s AND revoked_at IS NULL""",
                (acquisition_id,),
            )

    async def reference(
        self, acquisition_id: UUID, principal: Principal, boundary_id: UUID
    ) -> SealedInput | None:
        async with (
            self.pool.connection() as conn,
            conn.cursor(row_factory=class_row(SealedInput)) as cur,
        ):
            await cur.execute(
                f"""SELECT {_SEAL_COLUMNS} FROM uvibe.acquisitions
                    WHERE id = %s AND principal_id = %s AND boundary_id = %s
                      AND {_REFERENCE_AVAILABLE}
                      AND {_AUTHORIZED}""",  # noqa: S608
                (acquisition_id, principal.id, boundary_id),
            )
            return await cur.fetchone()

    async def due_integrity_checks(self, boundary_id: UUID) -> list[SealedInput]:
        async with (
            self.pool.connection() as conn,
            conn.cursor(row_factory=class_row(SealedInput)) as cur,
        ):
            await cur.execute(
                f"""SELECT {_SEAL_COLUMNS} FROM uvibe.acquisitions
                    WHERE boundary_id = %s AND check_at <= clock_timestamp()
                      AND {_REFERENCE_AVAILABLE}
                      AND {_AUTHORIZED}
                    ORDER BY check_at, id LIMIT %s""",  # noqa: S608
                (boundary_id, _BATCH),
            )
            return await cur.fetchall()

    async def record_integrity(self, acquisition_id: UUID, *, valid: bool) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                """UPDATE uvibe.acquisitions SET
                       check_at = CASE WHEN %s THEN clock_timestamp() + interval '60 seconds' END,
                       integrity_failed_at = CASE WHEN NOT %s THEN clock_timestamp() END
                   WHERE id = %s AND state = 'sealed' AND integrity_failed_at IS NULL
                     AND deletion_started_at IS NULL""",
                (valid, valid, acquisition_id),
            )

    async def prepare_cleanup(self, boundary_id: UUID) -> list[tuple[UUID, UUID | None]]:
        async with self.pool.connection() as conn:
            await conn.execute(
                """UPDATE uvibe.acquisitions SET state = 'stopped',
                       finished_at = clock_timestamp(),
                       failure = CASE WHEN revoked_at IS NOT NULL THEN 'authorization_revoked'
                           WHEN valid_until <= clock_timestamp() THEN 'authorization_expired'
                           WHEN state = 'pending' AND export_mechanism IS NULL
                               THEN 'pending_expired'
                           ELSE 'interrupted' END,
                       cleanup_at = clock_timestamp() + make_interval(secs => %s)
                   WHERE boundary_id = %s AND reserved_bytes > 0
                     AND state IN ('pending', 'transferring')
                     AND (export_mechanism IS NOT NULL
                          OR revoked_at IS NOT NULL OR valid_until <= clock_timestamp()
                          OR attempt_until <= clock_timestamp() OR fetch_exited_at IS NOT NULL
                          OR (state = 'pending'
                              AND admitted_at + interval '60 seconds' <= clock_timestamp()))""",
                (self.partial_retention_seconds, boundary_id),
            )
            result = await conn.execute(
                """WITH due AS (
                    SELECT id FROM uvibe.acquisitions
                    WHERE boundary_id = %s AND reserved_bytes > 0 AND fetch_reserved_bytes = 0 AND (
                        cleanup_at <= clock_timestamp()
                        OR (state = 'sealed' AND deletion_started_at IS NULL AND (
                            expires_at <= clock_timestamp() OR valid_until <= clock_timestamp()
                            OR revoked_at IS NOT NULL
                            OR integrity_failed_at IS NOT NULL))
                    )
                    ORDER BY COALESCE(cleanup_at, expires_at, finished_at), id LIMIT %s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE uvibe.acquisitions a SET
                    deletion_started_at = COALESCE(a.deletion_started_at, clock_timestamp()),
                    cleanup_at = clock_timestamp() + interval '5 seconds'
                FROM due WHERE a.id = due.id RETURNING a.id, a.token""",
                (boundary_id, _BATCH),
            )
            return await result.fetchall()

    async def release(self, acquisition_id: UUID) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                """UPDATE uvibe.acquisitions SET deleted_at = clock_timestamp(), reserved_bytes = 0,
                       cleanup_at = NULL, check_at = NULL
                   WHERE id = %s AND deletion_started_at IS NOT NULL AND reserved_bytes > 0""",
                (acquisition_id,),
            )
