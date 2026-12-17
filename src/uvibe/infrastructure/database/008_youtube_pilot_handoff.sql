-- The review is single-use. Network receipts learn their size and digest at sealing.
CREATE UNIQUE INDEX jobs_acquisition_once ON uvibe.jobs (acquisition_id)
    WHERE acquisition_id IS NOT NULL;

ALTER TABLE uvibe.acquisitions
    ADD COLUMN network_review_id uuid UNIQUE,
    ADD COLUMN conversion_token uuid UNIQUE REFERENCES uvibe.attempts (token),
    DROP CONSTRAINT acquisition_source_receipt,
    ADD CONSTRAINT acquisition_source_receipt CHECK (
        (network_review_id IS NULL AND conversion_token IS NULL AND (
            (export_mechanism IS NULL AND review_id IS NULL
                AND expected_bytes IS NULL AND expected_sha256 IS NULL
                AND original_host IS NOT NULL AND original_path IS NOT NULL
                AND original_host = ANY(destination_hosts) AND cardinality(destination_hosts) <= 4)
            OR (export_mechanism IS NOT NULL
                AND export_mechanism IN ('youtube_studio', 'synthetic_review')
                AND review_id IS NOT NULL AND provider_id = 'youtube'
                AND source_id COLLATE "C" ~ '^[A-Za-z0-9_-]{11}$'
                AND original_host IS NULL AND original_path IS NULL
                AND cardinality(destination_hosts) = 0
                AND expected_bytes IS NOT NULL AND expected_bytes BETWEEN 1 AND max_bytes
                AND expected_sha256 IS NOT NULL AND expected_sha256 ~ '^[0-9a-f]{64}$'
                AND final_origin IS NULL AND fetch_boundary_id IS NULL)
        ))
        OR (network_review_id IS NOT NULL AND provider_id = 'youtube'
            AND source_id = 'mwC_neW0v-c'
            AND original_host IS NULL AND original_path IS NULL
            AND cardinality(destination_hosts) BETWEEN 1 AND 4
            AND export_mechanism IS NULL AND review_id IS NULL
            AND expected_bytes IS NULL AND expected_sha256 IS NULL
            AND (state = 'granted') = (conversion_token IS NULL)
            AND (conversion_token IS NULL) = (fetch_boundary_id IS NULL)
            AND (state <> 'sealed' OR fetch_exited_at IS NOT NULL))
    );
