"""Build representative old-schema state in the disposable upgrade database."""

import hashlib

import psycopg

from uvibe.bootstrap.migrate import migration_scripts
from uvibe.config import Settings
from uvibe.infrastructure.database.connections import conninfo


def main() -> None:
    settings = Settings()
    if settings.database_name != "uvibe_upgrade":
        raise ValueError("upgrade fixture requires its disposable database")
    with psycopg.connect(conninfo(settings, "uvibe_migrator")) as conn:
        conn.execute("""
            CREATE TABLE uvibe_meta.migrations (
                component text NOT NULL,
                version text NOT NULL,
                checksum text NOT NULL,
                installed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY (component, version)
            )
        """)
        for component, version, script in migration_scripts()[:2]:
            conn.execute(script)
            conn.execute(
                "INSERT INTO uvibe_meta.migrations (component, version, checksum) "
                "VALUES (%s,%s,%s)",
                (component, version, hashlib.sha256(script.encode()).hexdigest()),
            )
        conn.execute("""
            INSERT INTO uvibe.jobs (id,idempotency_key,repetitions,state,generation,attempt_limit,
                                    next_check_at,failure)
            VALUES ('00000000-0000-4000-8000-000000000001','completed',1,'queued',1,3,now(),NULL),
                   ('00000000-0000-4000-8000-000000000002','pending',1,'queued',1,3,now(),NULL),
                   ('00000000-0000-4000-8000-000000000003','unconfirmed',1,'failed',1,3,NULL,
                    'attempt_stalled');
            INSERT INTO uvibe.attempts (job_id,generation,dispatch_id,artifact_id,outcome,
                                       token,boundary_id,claimed_at,exited_at,cleanup_at,failure)
            VALUES ('00000000-0000-4000-8000-000000000001',1,1,
                    '00000000-0000-4000-8000-000000000004','succeeded',
                    gen_random_uuid(),gen_random_uuid(),now(),now(),NULL,NULL),
                   ('00000000-0000-4000-8000-000000000002',1,2,
                    '00000000-0000-4000-8000-000000000005',NULL,
                    NULL,NULL,NULL,NULL,NULL,NULL),
                   ('00000000-0000-4000-8000-000000000003',1,3,
                    '00000000-0000-4000-8000-000000000006','failed',
                    gen_random_uuid(),gen_random_uuid(),now(),NULL,now(),'attempt_stalled');
            INSERT INTO uvibe.artifacts (id,job_id,generation,size,sha256)
            VALUES ('00000000-0000-4000-8000-000000000004',
                    '00000000-0000-4000-8000-000000000001',1,10,repeat('c',64));
            UPDATE uvibe.jobs SET state = 'succeeded', next_check_at = NULL,
                   artifact_id = '00000000-0000-4000-8000-000000000004'
            WHERE id = '00000000-0000-4000-8000-000000000001';
        """)


if __name__ == "__main__":
    main()
