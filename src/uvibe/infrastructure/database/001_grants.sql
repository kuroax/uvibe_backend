GRANT USAGE ON SCHEMA uvibe, uvibe_queue TO uvibe_api, uvibe_worker, uvibe_maintenance;
GRANT SELECT ON uvibe.jobs, uvibe.attempts TO uvibe_api, uvibe_worker, uvibe_maintenance;
GRANT SELECT ON uvibe.artifacts TO uvibe_api;
GRANT INSERT ON uvibe.jobs TO uvibe_api;
GRANT INSERT ON uvibe.attempts TO uvibe_api, uvibe_maintenance;
GRANT INSERT ON uvibe.artifacts TO uvibe_worker;
GRANT UPDATE (state, failure, artifact_id, next_check_at, updated_at)
    ON uvibe.jobs TO uvibe_api, uvibe_worker, uvibe_maintenance;
GRANT UPDATE (generation) ON uvibe.jobs TO uvibe_maintenance;
GRANT UPDATE (outcome, failure, reconcile_at, cleanup_at) ON uvibe.attempts
    TO uvibe_api, uvibe_worker, uvibe_maintenance;
GRANT UPDATE (token, boundary_id, claimed_at) ON uvibe.attempts TO uvibe_worker;
GRANT UPDATE (exited_at) ON uvibe.attempts TO uvibe_worker, uvibe_maintenance;
GRANT UPDATE (reserved) ON uvibe.attempts TO uvibe_maintenance;

REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA uvibe_queue FROM PUBLIC;
ALTER DEFAULT PRIVILEGES FOR ROLE uvibe_migrator REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
GRANT SELECT ON uvibe_queue.procrastinate_jobs TO uvibe_api, uvibe_worker, uvibe_maintenance;
GRANT INSERT ON uvibe_queue.procrastinate_jobs TO uvibe_api, uvibe_maintenance;
GRANT UPDATE ON uvibe_queue.procrastinate_jobs TO uvibe_worker, uvibe_maintenance;
GRANT SELECT ON uvibe_queue.procrastinate_workers TO uvibe_worker, uvibe_maintenance;
GRANT INSERT, UPDATE, DELETE ON uvibe_queue.procrastinate_workers TO uvibe_worker;
GRANT INSERT ON uvibe_queue.procrastinate_events TO uvibe_api, uvibe_worker, uvibe_maintenance;
GRANT USAGE ON SEQUENCE uvibe_queue.procrastinate_events_id_seq
    TO uvibe_api, uvibe_worker, uvibe_maintenance;
GRANT USAGE ON SEQUENCE uvibe_queue.procrastinate_jobs_id_seq TO uvibe_api, uvibe_maintenance;
GRANT USAGE ON SEQUENCE uvibe_queue.procrastinate_workers_id_seq TO uvibe_worker;
GRANT EXECUTE ON FUNCTION uvibe_queue.procrastinate_defer_jobs_v2(
    uvibe_queue.procrastinate_job_to_defer_v2[]
) TO uvibe_api, uvibe_maintenance;
GRANT EXECUTE ON FUNCTION uvibe_queue.procrastinate_fetch_job_v2(character varying[], bigint)
    TO uvibe_worker;
GRANT EXECUTE ON FUNCTION uvibe_queue.procrastinate_register_worker_v1(),
    uvibe_queue.procrastinate_unregister_worker_v1(bigint),
    uvibe_queue.procrastinate_update_heartbeat_v1(bigint),
    uvibe_queue.procrastinate_prune_stalled_workers_v1(double precision) TO uvibe_worker;
GRANT EXECUTE ON FUNCTION uvibe_queue.procrastinate_finish_job_v1(
    bigint, uvibe_queue.procrastinate_job_status, boolean
) TO uvibe_worker, uvibe_maintenance;
GRANT EXECUTE ON FUNCTION uvibe_queue.procrastinate_cancel_job_v1(bigint, boolean, boolean)
    TO uvibe_maintenance;
