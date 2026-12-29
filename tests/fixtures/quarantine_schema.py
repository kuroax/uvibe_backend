"""Install the acquisition ledger in a disposable database and provision a test-only role."""

import os
from importlib.resources import files

import psycopg
from psycopg import sql

with psycopg.connect(os.environ["UVIBE_SCOPED_ADMIN_DSN"]) as conn:
    conn.execute("CREATE SCHEMA uvibe")
    for migration in (
        "001_jobs.sql",
        "003_media_profiles.sql",
        "004_scoped_acquisition.sql",
        "005_isolated_fetch.sql",
        "006_owned_import.sql",
        "007_sealed_conversion_input.sql",
        "008_youtube_pilot_handoff.sql",
        "010_pilot_processing_profile.sql",
        "011_local_youtube.sql",
        "013_youtube_discovery.sql",
    ):
        conn.execute(files("uvibe.infrastructure.database").joinpath(migration).read_text())
    conn.execute(
        sql.SQL("CREATE ROLE uvibe_scoped_test LOGIN PASSWORD {}").format(
            sql.Literal(os.environ["UVIBE_SCOPED_PASSWORD"])
        )
    )
    conn.execute("GRANT USAGE ON SCHEMA uvibe TO uvibe_scoped_test")
    conn.execute("GRANT SELECT, INSERT, UPDATE ON uvibe.acquisitions TO uvibe_scoped_test")
    import_password = os.environ.get("UVIBE_IMPORT_TEST_PASSWORD")
    if import_password:
        conn.execute(
            sql.SQL("CREATE ROLE uvibe_import LOGIN PASSWORD {}").format(
                sql.Literal(import_password)
            )
        )
        conn.execute("GRANT USAGE ON SCHEMA uvibe TO uvibe_import")
        conn.execute("GRANT SELECT, INSERT, UPDATE ON uvibe.acquisitions TO uvibe_import")
