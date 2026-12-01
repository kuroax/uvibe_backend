-- Existing in-process attempts retain the 004 accounting and cleanup rules.
ALTER TABLE uvibe.acquisitions
    ADD COLUMN fetch_boundary_id uuid UNIQUE,
    ADD COLUMN fetch_exited_at timestamptz,
    ADD COLUMN fetch_reserved_bytes integer NOT NULL DEFAULT 0,
    ADD CHECK (fetch_boundary_id IS NOT NULL OR fetch_exited_at IS NULL),
    ADD CHECK (fetch_reserved_bytes = CASE
        WHEN fetch_boundary_id IS NULL OR fetch_exited_at IS NOT NULL THEN 0
        ELSE max_bytes END),
    ADD CHECK (deleted_at IS NULL OR fetch_reserved_bytes = 0);
