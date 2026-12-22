ALTER TABLE uvibe.jobs
    DROP CONSTRAINT jobs_failure_check,
    ADD CONSTRAINT jobs_failure_check CHECK (failure IN (
        'process_failed','deadline_exceeded','storage_unavailable','invalid_output',
        'attempt_stalled','dispatch_unavailable','unsupported_media','resource_exhausted',
        'authorization_revoked','authorization_expired'
    ));

ALTER TABLE uvibe.attempts
    DROP CONSTRAINT attempts_failure_check,
    ADD CONSTRAINT attempts_failure_check CHECK (failure IN (
        'process_failed','deadline_exceeded','storage_unavailable','invalid_output',
        'attempt_stalled','dispatch_unavailable','unsupported_media','resource_exhausted',
        'authorization_revoked','authorization_expired'
    ));
