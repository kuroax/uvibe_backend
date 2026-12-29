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
            AND discover_cdn AND max_bytes = 1310720)
    ),
    DROP CONSTRAINT acquisition_discovery_receipt,
    ADD CONSTRAINT acquisition_discovery_receipt CHECK (
        (NOT discover_cdn AND resource_sha256 IS NULL)
        OR (discover_cdn AND network_review_id IS NOT NULL AND processing_profile IS NOT NULL
            AND processing_profile IN ('local-webm-4s', 'youtube-webm')
            AND ((state <> 'sealed' AND resource_sha256 IS NULL)
                OR (state = 'sealed' AND resource_sha256 IS NOT NULL
                    AND resource_sha256 ~ '^[0-9a-f]{64}$'
                    AND final_origin COLLATE "C" ~ '^https://rr?[0-9]{1,4}---sn-[a-z0-9-]{1,63}\.googlevideo\.com$'
                    AND final_origin <> 'https://rr1---sn-test.googlevideo.com')))
    );

-- The API may issue only this policy's one-job authority. Its identifier fills
-- the existing network authority slot without impersonating an operator review.
CREATE FUNCTION uvibe.youtube_policy_acquisition(
    principal uuid, video text, existing uuid, byte_limit integer
) RETURNS uuid LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE
    acquisition uuid;
    issued_at timestamptz;
BEGIN
    IF existing IS NOT NULL THEN
        SELECT id INTO acquisition FROM uvibe.acquisitions
        WHERE id = existing AND principal_id = principal AND source_id = video
          AND processing_profile = 'youtube-webm';
        RETURN acquisition;
    END IF;

    acquisition := gen_random_uuid();
    issued_at := clock_timestamp();
    INSERT INTO uvibe.acquisitions (
        id, principal_id, provider_id, source_id, destination_hosts, operation,
        max_bytes, valid_from, valid_until, network_review_id, processing_profile, discover_cdn
    ) VALUES (
        acquisition, principal, 'youtube', video, '{}', 'quarantine', byte_limit,
        issued_at, issued_at + interval '10 minutes', acquisition, 'youtube-webm', true
    );
    RETURN acquisition;
END;
$$;
REVOKE ALL ON FUNCTION uvibe.youtube_policy_acquisition(uuid, text, uuid, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION uvibe.youtube_policy_acquisition(uuid, text, uuid, integer) TO uvibe_api;
GRANT SELECT ON uvibe.acquisitions TO uvibe_worker;
GRANT UPDATE (state, boundary_id, admitted_at, reserved_bytes, fetch_boundary_id,
    conversion_token, fetch_reserved_bytes, token, started_at, attempt_until, fetch_exited_at,
    object_id, final_origin, received_bytes, sha256, resource_sha256, finished_at, expires_at,
    check_at, failure, cleanup_at, integrity_failed_at, deletion_started_at, deleted_at)
    ON uvibe.acquisitions TO uvibe_worker;
