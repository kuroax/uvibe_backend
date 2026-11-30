-- This ledger has no grants to the API, worker or maintenance runtime roles.
CREATE TABLE uvibe.acquisitions (
    id uuid PRIMARY KEY,
    principal_id uuid NOT NULL,
    provider_id text NOT NULL,
    source_id text NOT NULL,
    original_host text NOT NULL,
    original_path text NOT NULL,
    destination_hosts text[] NOT NULL,
    operation text NOT NULL CHECK (operation = 'quarantine'),
    max_bytes integer NOT NULL CHECK (max_bytes BETWEEN 1 AND 65536),
    valid_from timestamptz NOT NULL,
    valid_until timestamptz NOT NULL CHECK (valid_until > valid_from
        AND valid_until <= valid_from + interval '24 hours'),
    revoked_at timestamptz,
    state text NOT NULL DEFAULT 'granted'
        CHECK (state IN ('granted', 'pending', 'transferring', 'sealed', 'stopped')),
    boundary_id uuid,
    admitted_at timestamptz,
    token uuid UNIQUE,
    started_at timestamptz,
    attempt_until timestamptz,
    finished_at timestamptz,
    failure text,
    object_id uuid UNIQUE,
    final_origin text,
    received_bytes integer CHECK (received_bytes BETWEEN 1 AND max_bytes),
    sha256 text CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    expires_at timestamptz,
    check_at timestamptz,
    integrity_failed_at timestamptz,
    cleanup_at timestamptz,
    deletion_started_at timestamptz,
    deleted_at timestamptz,
    reserved_bytes integer NOT NULL DEFAULT 0,
    CHECK (original_host = ANY(destination_hosts) AND cardinality(destination_hosts) <= 4),
    CHECK ((state = 'granted') = (boundary_id IS NULL AND admitted_at IS NULL)),
    CHECK ((token IS NULL) = (started_at IS NULL) AND
           (token IS NULL) = (attempt_until IS NULL)),
    CHECK (state <> 'transferring' OR (token IS NOT NULL AND reserved_bytes = 2 * max_bytes)),
    CHECK ((state = 'stopped') = (failure IS NOT NULL)),
    CHECK ((state IN ('sealed', 'stopped')) = (finished_at IS NOT NULL)),
    CHECK ((state = 'sealed') = (object_id IS NOT NULL AND final_origin IS NOT NULL
            AND received_bytes IS NOT NULL AND sha256 IS NOT NULL AND expires_at IS NOT NULL)),
    CHECK (deleted_at IS NULL OR (deletion_started_at IS NOT NULL AND cleanup_at IS NULL)),
    CHECK (deletion_started_at IS NULL OR state IN ('sealed', 'stopped')),
    CHECK (state <> 'sealed' OR (object_id = token AND expires_at > finished_at)),
    CHECK (reserved_bytes = CASE
        WHEN state = 'granted' OR deleted_at IS NOT NULL THEN 0
        WHEN state = 'sealed' THEN received_bytes
        ELSE 2 * max_bytes END)
);

CREATE INDEX acquisition_reserved ON uvibe.acquisitions (id) WHERE reserved_bytes > 0;
CREATE INDEX acquisition_integrity_due ON uvibe.acquisitions (check_at, id)
    WHERE check_at IS NOT NULL AND deleted_at IS NULL;
