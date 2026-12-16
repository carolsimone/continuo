-- worker_connections.job_capacity: the Job capacity the worker offered in the
-- Hello of the connection that last took its lease. A claim gives a tenant no
-- more Jobs at once than the worker a launch hands its work to offers. NULL
-- while the worker has named none: a row written before this column keeps NULL
-- until the worker's next Hello, and limits its tenant by the tenant's Job
-- share and MAX_CONCURRENT_JOBS alone until then.
ALTER TABLE worker_connections ADD COLUMN job_capacity integer;
ALTER TABLE worker_connections ADD CONSTRAINT worker_connections_job_capacity_check CHECK (job_capacity >= 1);

COMMENT ON COLUMN worker_connections.job_capacity IS 'the Job capacity the worker offered in the Hello of the connection that last took its lease; NULL while it has named none';
