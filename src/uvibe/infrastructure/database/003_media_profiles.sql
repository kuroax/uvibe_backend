ALTER TABLE uvibe.jobs
    ADD COLUMN operation text,
    ADD COLUMN fixture text,
    ALTER COLUMN repetitions DROP NOT NULL,
    ADD CONSTRAINT job_workload CHECK (
        (repetitions IS NOT NULL AND operation IS NULL AND fixture IS NULL)
        OR (repetitions IS NULL AND operation IS NOT NULL AND fixture IS NOT NULL
            AND operation IN ('extract-mp3', 'wav-to-mp3', 'remux-mp4', 'transcode-mp4')
            AND fixture IN ('av-mp4', 'video-mp4', 'av-mkv', 'tone-wav'))
    ),
    DROP CONSTRAINT jobs_failure_check,
    ADD CONSTRAINT jobs_failure_check CHECK (failure IN (
        'process_failed','deadline_exceeded','storage_unavailable','invalid_output',
        'attempt_stalled','dispatch_unavailable','unsupported_media','resource_exhausted'
    ));

ALTER TABLE uvibe.attempts
    DROP CONSTRAINT attempts_failure_check,
    ADD CONSTRAINT attempts_failure_check CHECK (failure IN (
        'process_failed','deadline_exceeded','storage_unavailable','invalid_output',
        'attempt_stalled','dispatch_unavailable','unsupported_media','resource_exhausted'
    ));
