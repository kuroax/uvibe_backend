-- Preserve issued grants and allow the prior API to issue its original limit on rollback.
ALTER TABLE uvibe.acquisitions
    DROP CONSTRAINT acquisitions_max_bytes_check,
    ADD CONSTRAINT acquisitions_max_bytes_check CHECK (
        (processing_profile IS NULL AND max_bytes BETWEEN 1 AND 65536)
        OR (processing_profile IS NOT DISTINCT FROM 'local-webm-4s'
            AND network_review_id IS NOT NULL AND max_bytes = 65536)
        OR (processing_profile IS NOT DISTINCT FROM 'synthetic-webm-285s'
            AND network_review_id IS NOT NULL AND source_id = 'mwC_neW0v-c'
            AND destination_hosts = ARRAY['rr1---sn-test.googlevideo.com']
            AND max_bytes BETWEEN 1 AND 1310720)
        OR (processing_profile IS NOT DISTINCT FROM 'youtube-webm'
            AND network_review_id IS NOT NULL AND network_review_id = id
            AND discover_cdn AND max_bytes IN (1310720, 2621440))
    );
