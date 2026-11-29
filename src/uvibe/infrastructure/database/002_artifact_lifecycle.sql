ALTER TABLE uvibe.artifacts ADD COLUMN published_at timestamptz;
UPDATE uvibe.artifacts a SET published_at = j.updated_at
    FROM uvibe.jobs j WHERE (j.id, j.artifact_id) = (a.job_id, a.id);
ALTER TABLE uvibe.artifacts
    ALTER COLUMN published_at SET NOT NULL,
    ADD COLUMN expires_at timestamptz,
    ADD COLUMN delete_check_at timestamptz,
    ADD COLUMN deletion_started_at timestamptz,
    ADD COLUMN deleted_at timestamptz,
    ADD CONSTRAINT artifact_retention_order CHECK (
        (expires_at IS NULL OR expires_at > published_at)
        AND (delete_check_at IS NULL OR delete_check_at >= expires_at)
        AND (deletion_started_at IS NULL OR
             (expires_at IS NOT NULL AND deletion_started_at >= expires_at))
        AND (deleted_at IS NULL OR
             (deletion_started_at IS NOT NULL AND deleted_at >= deletion_started_at))
        AND ((delete_check_at IS NOT NULL) = (expires_at IS NOT NULL AND deleted_at IS NULL))
    );

CREATE INDEX artifacts_deletion_due ON uvibe.artifacts (delete_check_at, id)
    WHERE delete_check_at IS NOT NULL;
CREATE INDEX artifacts_present ON uvibe.artifacts (id) WHERE deleted_at IS NULL;

ALTER TABLE uvibe.attempts ADD CONSTRAINT released_attempt_is_settled CHECK (
    reserved OR (outcome IS NOT NULL AND cleanup_at IS NULL
                 AND (token IS NULL OR exited_at IS NOT NULL))
);

CREATE TABLE uvibe.storage_accounting (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    consistent boolean NOT NULL DEFAULT false,
    checked_at timestamptz
);
INSERT INTO uvibe.storage_accounting DEFAULT VALUES;

GRANT SELECT ON uvibe.storage_accounting TO uvibe_api, uvibe_maintenance;
GRANT UPDATE (consistent, checked_at) ON uvibe.storage_accounting TO uvibe_maintenance;
GRANT SELECT ON uvibe.artifacts TO uvibe_maintenance;
GRANT UPDATE (delete_check_at, deletion_started_at, deleted_at)
    ON uvibe.artifacts TO uvibe_maintenance;
