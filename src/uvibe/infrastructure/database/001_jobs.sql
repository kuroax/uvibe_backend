CREATE TABLE uvibe.jobs (
    id uuid PRIMARY KEY,
    idempotency_key text NOT NULL UNIQUE CHECK (length(idempotency_key) BETWEEN 1 AND 128),
    repetitions integer NOT NULL CHECK (repetitions BETWEEN 1 AND 1024),
    state text NOT NULL CHECK (state IN ('queued','running','retryable','succeeded','failed','cancelled')),
    generation integer NOT NULL CHECK (generation > 0),
    attempt_limit integer NOT NULL CHECK (attempt_limit BETWEEN generation AND 5),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    next_check_at timestamptz,
    failure text CHECK (failure IN ('process_failed','deadline_exceeded','storage_unavailable',
        'invalid_output','attempt_stalled','dispatch_unavailable')),
    artifact_id uuid UNIQUE,
    CHECK ((state = 'succeeded') = (artifact_id IS NOT NULL)),
    CHECK ((state IN ('failed','retryable')) = (failure IS NOT NULL)),
    CHECK ((state IN ('queued','running','retryable')) = (next_check_at IS NOT NULL))
);

CREATE TABLE uvibe.attempts (
    job_id uuid NOT NULL REFERENCES uvibe.jobs(id),
    generation integer NOT NULL CHECK (generation > 0),
    dispatch_id bigint NOT NULL UNIQUE,
    artifact_id uuid NOT NULL UNIQUE,
    token uuid UNIQUE,
    boundary_id uuid,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    claimed_at timestamptz,
    outcome text CHECK (outcome IN ('retryable','succeeded','failed','cancelled','superseded')),
    failure text CHECK (failure IN ('process_failed','deadline_exceeded','storage_unavailable',
        'invalid_output','attempt_stalled','dispatch_unavailable')),
    exited_at timestamptz,
    cleanup_at timestamptz,
    reconcile_at timestamptz,
    reserved boolean NOT NULL DEFAULT true,
    PRIMARY KEY (job_id, generation),
    UNIQUE (job_id, generation, artifact_id),
    CHECK ((token IS NULL) = (boundary_id IS NULL)),
    CHECK ((token IS NULL) = (claimed_at IS NULL)),
    CHECK (outcome NOT IN ('failed','retryable') OR failure IS NOT NULL),
    CHECK (exited_at IS NULL OR token IS NOT NULL),
    CHECK (outcome IS NOT NULL OR (cleanup_at IS NULL AND reconcile_at IS NULL))
);

CREATE TABLE uvibe.artifacts (
    id uuid PRIMARY KEY,
    job_id uuid NOT NULL UNIQUE,
    generation integer NOT NULL,
    size bigint NOT NULL CHECK (size > 0),
    sha256 text NOT NULL CHECK (sha256 ~ '^[a-f0-9]{64}$'),
    UNIQUE (job_id, id),
    FOREIGN KEY (job_id, generation, id) REFERENCES uvibe.attempts(job_id, generation, artifact_id)
);

ALTER TABLE uvibe.jobs ADD FOREIGN KEY (id, generation)
    REFERENCES uvibe.attempts(job_id, generation) DEFERRABLE INITIALLY DEFERRED;
ALTER TABLE uvibe.jobs ADD FOREIGN KEY (id, artifact_id) REFERENCES uvibe.artifacts(job_id, id);

CREATE INDEX jobs_due ON uvibe.jobs (next_check_at, id) WHERE next_check_at IS NOT NULL;
CREATE INDEX attempts_queue_due ON uvibe.attempts (reconcile_at, dispatch_id)
    WHERE reconcile_at IS NOT NULL;
CREATE INDEX attempts_cleanup_due ON uvibe.attempts (cleanup_at, dispatch_id)
    WHERE cleanup_at IS NOT NULL;
CREATE INDEX attempts_reserved ON uvibe.attempts (dispatch_id) WHERE reserved;
CREATE INDEX attempts_boundary ON uvibe.attempts (boundary_id) WHERE exited_at IS NULL;
