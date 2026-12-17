ALTER TABLE uvibe.jobs
    ADD COLUMN youtube_video_id text,
    DROP CONSTRAINT job_workload,
    ADD CONSTRAINT job_workload CHECK (
        (repetitions IS NOT NULL AND operation IS NULL AND fixture IS NULL
            AND acquisition_id IS NULL AND youtube_video_id IS NULL)
        OR (repetitions IS NULL AND operation IS NOT NULL AND (
            (acquisition_id IS NULL AND youtube_video_id IS NULL AND fixture IS NOT NULL
                AND operation IN ('extract-mp3', 'wav-to-mp3', 'remux-mp4', 'transcode-mp4')
                AND fixture IN ('av-mp4', 'video-mp4', 'av-mkv', 'tone-wav'))
            OR (acquisition_id IS NOT NULL AND youtube_video_id IS NULL
                AND fixture IS NULL AND operation = 'extract-mp3')
            OR (acquisition_id IS NULL AND youtube_video_id IS NOT NULL
                AND youtube_video_id COLLATE "C" ~ '^[A-Za-z0-9_-]{11}$'
                AND fixture IS NULL AND operation = 'extract-mp3')
        ))
    );
