-- worker_connections.max_job_sizes: the maximum Job size the worker told on its
-- current or last connection, the most memory and CPU an admin lets a team ask
-- for one of its nodes (the chart's worker.maxJobSize): a JSON object of default
-- and projects, each an object of memory_bytes and cpu_millicores, an amount
-- that is not set left out. max_job_sizes_told_at is when it was stored, on this
-- database's clock, which orders the events that carry it. Both are NULL while
-- the worker has told none.
ALTER TABLE worker_connections
    ADD COLUMN max_job_sizes jsonb,
    ADD COLUMN max_job_sizes_told_at timestamptz,
    ADD CONSTRAINT worker_connections_max_job_sizes_check CHECK ((max_job_sizes IS NULL) = (max_job_sizes_told_at IS NULL));

COMMENT ON COLUMN worker_connections.max_job_sizes IS 'the maximum Job size the worker told on its current or last connection: {default, projects}, each amount {memory_bytes, cpu_millicores}; NULL while it has told none';
COMMENT ON COLUMN worker_connections.max_job_sizes_told_at IS 'when max_job_sizes was stored, on this database''s clock; NULL while the worker has told none';
