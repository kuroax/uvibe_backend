-- The private operator uses the same admission and deletion ledger as network transfers.
ALTER TABLE uvibe.acquisitions
    ALTER COLUMN original_host DROP NOT NULL,
    ALTER COLUMN original_path DROP NOT NULL,
    ADD COLUMN export_mechanism text,
    ADD COLUMN review_id uuid,
    ADD COLUMN expected_bytes integer,
    ADD COLUMN expected_sha256 text,
    DROP CONSTRAINT acquisitions_check2,
    DROP CONSTRAINT acquisitions_check5,
    DROP CONSTRAINT acquisitions_check8,
    DROP CONSTRAINT acquisitions_check12,
    ADD CONSTRAINT acquisition_source_receipt CHECK (
        (export_mechanism IS NULL AND review_id IS NULL
            AND expected_bytes IS NULL AND expected_sha256 IS NULL
            AND original_host IS NOT NULL AND original_path IS NOT NULL
            AND original_host = ANY(destination_hosts) AND cardinality(destination_hosts) <= 4)
        OR
        (export_mechanism IS NOT NULL AND export_mechanism IN ('youtube_studio', 'synthetic_review')
            AND review_id IS NOT NULL AND provider_id = 'youtube'
            AND source_id COLLATE "C" ~ '^[A-Za-z0-9_-]{11}$'
            AND original_host IS NULL AND original_path IS NULL AND cardinality(destination_hosts) = 0
            AND expected_bytes IS NOT NULL AND expected_bytes BETWEEN 1 AND max_bytes
            AND expected_sha256 IS NOT NULL AND expected_sha256 ~ '^[0-9a-f]{64}$'
            AND final_origin IS NULL AND fetch_boundary_id IS NULL)
    ),
    ADD CONSTRAINT acquisition_transfer_fence CHECK (state <> 'transferring' OR token IS NOT NULL),
    ADD CONSTRAINT acquisition_sealed_receipt CHECK (
        (state = 'sealed') = (object_id IS NOT NULL AND received_bytes IS NOT NULL
            AND sha256 IS NOT NULL AND expires_at IS NOT NULL
            AND (final_origin IS NOT NULL OR export_mechanism IS NOT NULL))
        AND (state <> 'sealed' OR export_mechanism IS NULL
            OR (received_bytes = expected_bytes AND sha256 = expected_sha256))
    ),
    ADD CONSTRAINT acquisition_reserved_copies CHECK (reserved_bytes = CASE
        WHEN state = 'granted' OR deleted_at IS NOT NULL THEN 0
        WHEN state = 'sealed' THEN received_bytes
        WHEN export_mechanism IS NOT NULL THEN max_bytes
        ELSE 2 * max_bytes END);
