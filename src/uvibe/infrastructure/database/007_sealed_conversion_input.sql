ALTER TABLE uvibe.jobs
    ADD COLUMN acquisition_id uuid REFERENCES uvibe.acquisitions (id),
    DROP CONSTRAINT job_workload,
    ADD CONSTRAINT job_workload CHECK (
        (repetitions IS NOT NULL AND operation IS NULL AND fixture IS NULL
            AND acquisition_id IS NULL)
        OR (repetitions IS NULL AND operation IS NOT NULL AND (
            (acquisition_id IS NULL AND fixture IS NOT NULL
                AND operation IN ('extract-mp3', 'wav-to-mp3', 'remux-mp4', 'transcode-mp4')
                AND fixture IN ('av-mp4', 'video-mp4', 'av-mkv', 'tone-wav'))
            OR (acquisition_id IS NOT NULL AND fixture IS NULL AND operation = 'extract-mp3')
        ))
    );
