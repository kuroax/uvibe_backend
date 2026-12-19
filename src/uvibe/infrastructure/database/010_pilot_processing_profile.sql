-- The extended budget belongs to a single synthetic network pilot profile.
ALTER TABLE uvibe.acquisitions
    ADD COLUMN processing_profile text,
    DROP CONSTRAINT acquisitions_max_bytes_check,
    ADD CONSTRAINT acquisitions_max_bytes_check CHECK (
        (processing_profile IS NULL AND max_bytes BETWEEN 1 AND 65536)
        OR (processing_profile IS NOT NULL AND processing_profile = 'synthetic-webm-285s'
            AND network_review_id IS NOT NULL
            AND destination_hosts = ARRAY['rr1---sn-test.googlevideo.com']
            AND max_bytes BETWEEN 1 AND 1310720)
    );
