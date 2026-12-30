"""Explicit local provisioning and forward-only PostgreSQL schema installation."""

import argparse
import hashlib
import os
from importlib.resources import files

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

from uvibe.config import Settings
from uvibe.infrastructure.database.connections import conninfo

ROLES = ("uvibe_migrator", "uvibe_api", "uvibe_worker", "uvibe_maintenance")
SCHEMAS = ("uvibe", "uvibe_queue", "uvibe_meta")
MIGRATION_LOCK = 8391045576241002
QUEUE_VERSION = "3.12.0"


def provision(*, if_uninitialized: bool = False) -> None:
    settings = Settings()
    passwords = {role: os.environ[f"{role.upper()}_PASSWORD"] for role in ROLES}
    admin_password = os.environ["POSTGRES_PASSWORD"]
    if not all(passwords.values()) or len({admin_password, *passwords.values()}) != len(ROLES) + 1:
        raise ValueError("provisioning requires distinct nonempty database passwords")
    dsn = make_conninfo(
        host=settings.database_host,
        port=settings.database_port,
        dbname=settings.database_name,
        user=os.environ.get("POSTGRES_USER", "uvibe"),
        password=admin_password,
        connect_timeout=2,
    )
    with psycopg.connect(dsn) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK,))
        if if_uninitialized:
            existing = conn.execute(
                """
                SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = ANY(%s))
                    OR EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = ANY(%s))
                """,
                (list(ROLES), list(SCHEMAS)),
            ).fetchone()
            if existing and existing[0]:
                return
        db = sql.Identifier(settings.database_name)
        conn.execute(sql.SQL("REVOKE CONNECT, TEMP ON DATABASE {} FROM PUBLIC").format(db))
        conn.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
        for role, password in passwords.items():
            identifier = sql.Identifier(role)
            if (
                conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone()
                is None
            ):
                conn.execute(sql.SQL("CREATE ROLE {}").format(identifier))
            conn.execute(
                sql.SQL(
                    "ALTER ROLE {} LOGIN NOSUPERUSER NOINHERIT NOCREATEDB NOCREATEROLE "
                    "NOREPLICATION NOBYPASSRLS PASSWORD {}"
                ).format(identifier, sql.Literal(password))
            )
            conn.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(db, identifier))
        for schema in SCHEMAS:
            conn.execute(
                sql.SQL("CREATE SCHEMA IF NOT EXISTS {} AUTHORIZATION uvibe_migrator").format(
                    sql.Identifier(schema)
                )
            )


def migration_scripts() -> tuple[tuple[str, str, str], ...]:
    business = files("uvibe.infrastructure.database").joinpath("001_jobs.sql").read_text()
    queue = files("procrastinate").joinpath("sql", "schema.sql").read_text()
    grants = files("uvibe.infrastructure.database").joinpath("001_grants.sql").read_text()
    lifecycle = (
        files("uvibe.infrastructure.database").joinpath("002_artifact_lifecycle.sql").read_text()
    )
    return (
        ("queue", QUEUE_VERSION, queue),
        ("business", "001", business + "\n" + grants),
        ("business", "002", lifecycle),
        (
            "business",
            "003",
            files("uvibe.infrastructure.database").joinpath("003_media_profiles.sql").read_text(),
        ),
        (
            "business",
            "004",
            files("uvibe.infrastructure.database")
            .joinpath("004_scoped_acquisition.sql")
            .read_text(),
        ),
        (
            "business",
            "005",
            files("uvibe.infrastructure.database").joinpath("005_isolated_fetch.sql").read_text(),
        ),
        (
            "business",
            "006",
            files("uvibe.infrastructure.database").joinpath("006_owned_import.sql").read_text(),
        ),
        (
            "business",
            "007",
            files("uvibe.infrastructure.database")
            .joinpath("007_sealed_conversion_input.sql")
            .read_text(),
        ),
        (
            "business",
            "008",
            files("uvibe.infrastructure.database")
            .joinpath("008_youtube_pilot_handoff.sql")
            .read_text(),
        ),
        (
            "business",
            "009",
            files("uvibe.infrastructure.database")
            .joinpath("009_youtube_conversion_input.sql")
            .read_text(),
        ),
        (
            "business",
            "010",
            files("uvibe.infrastructure.database")
            .joinpath("010_pilot_processing_profile.sql")
            .read_text(),
        ),
        (
            "business",
            "011",
            files("uvibe.infrastructure.database").joinpath("011_local_youtube.sql").read_text(),
        ),
        (
            "business",
            "012",
            files("uvibe.infrastructure.database")
            .joinpath("012_grant_publication.sql")
            .read_text(),
        ),
        (
            "business",
            "013",
            files("uvibe.infrastructure.database")
            .joinpath("013_youtube_discovery.sql")
            .read_text(),
        ),
        (
            "business",
            "014",
            files("uvibe.infrastructure.database").joinpath("014_youtube_policy.sql").read_text(),
        ),
        (
            "business",
            "015",
            files("uvibe.infrastructure.database")
            .joinpath("015_youtube_input_ceiling.sql")
            .read_text(),
        ),
    )


def migrate() -> None:
    with psycopg.connect(conninfo(Settings(), "uvibe_migrator")) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK,))
        conn.execute("SET LOCAL statement_timeout = '30s'")
        conn.execute("SET LOCAL search_path = uvibe_queue, pg_catalog")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS uvibe_meta.migrations (
                component text NOT NULL,
                version text NOT NULL,
                checksum text NOT NULL,
                installed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY (component, version)
            )
        """)
        for component, version, script in migration_scripts():
            checksum = hashlib.sha256(script.encode()).hexdigest()
            current = conn.execute(
                "SELECT checksum FROM uvibe_meta.migrations WHERE component = %s AND version = %s",
                (component, version),
            ).fetchone()
            if current is not None:
                if current[0] != checksum:
                    raise ValueError("installed migration checksum mismatch")
                continue
            conn.execute(script)
            conn.execute(
                "INSERT INTO uvibe_meta.migrations (component, version, checksum) "
                "VALUES (%s,%s,%s)",
                (component, version, checksum),
            )
            print(f"Applied {component} {version}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("provision", "migrate"))
    parser.add_argument("--if-uninitialized", action="store_true")
    args = parser.parse_args()
    action = args.action
    if args.if_uninitialized and action != "provision":
        parser.error("--if-uninitialized requires the provision action")
    try:
        if action == "provision":
            provision(if_uninitialized=args.if_uninitialized)
        else:
            migrate()
    except (psycopg.Error, KeyError, ValueError) as exc:
        parser.exit(1, f"{action} failed ({type(exc).__name__})\n")


if __name__ == "__main__":
    main()
