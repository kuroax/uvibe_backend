"""Private Linux operator command for registering, importing and reconciling owned media."""

import argparse
import asyncio
import json
import sys
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
from psycopg_pool import PoolTimeout

from uvibe.config import Settings
from uvibe.features.media_sources.acquisition import AcquisitionRejected
from uvibe.features.media_sources.coordinator import (
    AcquisitionCoordinator,
    InvalidQuarantineInput,
    QuarantineBusy,
)
from uvibe.features.media_sources.owned import (
    ExportMechanism,
    ImportGrant,
    LocalExportReceipt,
    OwnedImport,
)
from uvibe.features.media_sources.scoped import Principal
from uvibe.features.media_sources.youtube import validate_youtube_source
from uvibe.infrastructure.database.acquisitions import PostgresAcquisitions
from uvibe.infrastructure.database.connections import database
from uvibe.infrastructure.owned_input import reviewed_input
from uvibe.infrastructure.quarantine import LocalQuarantine


async def run(args: argparse.Namespace, settings: Settings) -> bool:
    if sys.platform != "linux" or settings.environment != "local":
        raise ValueError("owned import requires a private Linux local environment")
    if not args.quarantine_root.is_absolute():
        raise ValueError("quarantine root must be absolute")
    quarantine = LocalQuarantine(args.quarantine_root)
    if args.action == "init":
        quarantine.provision()
        return True

    async with database(settings, "uvibe_import") as pool:
        store = PostgresAcquisitions(pool)
        lifecycle = AcquisitionCoordinator(store, quarantine)
        if args.action == "reconcile":
            print(await lifecycle.reconcile())
            return True
        principal = Principal(args.principal)
        if args.action == "authorize":
            now = datetime.now(UTC)
            grant = ImportGrant(
                uuid4(),
                principal.id,
                validate_youtube_source(args.video),
                LocalExportReceipt(
                    ExportMechanism(args.mechanism), args.review_id, args.size, args.sha256
                ),
                args.max_bytes,
                now,
                now + timedelta(seconds=args.valid_seconds),
            )
            await store.register_import(grant)
            print(grant.acquisition_id)
            return True
        if args.action == "import":
            return await OwnedImport(store, quarantine).run(
                principal,
                args.id,
                validate_youtube_source(args.video),
                partial(reviewed_input, args.input_directory, args.name),
            )
        existing_grant = await store.import_grant(args.id)
        if existing_grant is None or existing_grant.principal_id != principal.id:
            return False
        if args.action == "cancel":
            return await lifecycle.cancel(principal, args.id)
        if args.action == "revoke":
            await store.revoke(args.id)
            return True
        sealed = await lifecycle.reference(principal, args.id)
        if sealed is None:
            return False
        print(
            json.dumps(
                {
                    "import_id": str(sealed.acquisition_id),
                    "object_id": str(sealed.object_id),
                    "video_id": sealed.source_id,
                    "export_mechanism": sealed.export_mechanism,
                    "review_id": str(sealed.review_id),
                    "final_origin": sealed.final_origin,
                    "size": sealed.size,
                    "sha256": sealed.sha256,
                    "expires_at": min(sealed.expires_at, sealed.authorization_until).isoformat(),
                }
            )
        )
        return True


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quarantine-root", required=True, type=Path)
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("init")
    actions.add_parser("reconcile")
    authorize = actions.add_parser("authorize")
    authorize.add_argument("--video", required=True)
    authorize.add_argument("--review-id", required=True, type=UUID)
    authorize.add_argument("--mechanism", required=True, choices=tuple(ExportMechanism))
    for name in ("size", "max-bytes", "valid-seconds"):
        authorize.add_argument(f"--{name}", required=True, type=int)
    authorize.add_argument("--sha256", required=True)
    for action in ("import", "reference", "cancel", "revoke"):
        sub = actions.add_parser(action)
        sub.add_argument("--principal", required=True, type=UUID)
        sub.add_argument("--id", required=True, type=UUID)
        if action == "import":
            sub.add_argument("--video", required=True)
            sub.add_argument("--input-directory", required=True, type=Path)
            sub.add_argument("--name", required=True)
    authorize.add_argument("--principal", required=True, type=UUID)

    args = parser.parse_args()
    try:
        if asyncio.run(run(args, Settings())):
            return
    except (
        AcquisitionRejected,
        InvalidQuarantineInput,
        OSError,
        PoolTimeout,
        QuarantineBusy,
        ValueError,
        psycopg.Error,
    ) as exc:
        parser.exit(1, f"owned import command failed ({type(exc).__name__})\n")
    parser.exit(1, "owned import command denied or incomplete\n")


if __name__ == "__main__":
    main()
