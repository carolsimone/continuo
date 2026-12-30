CREATE TABLE worker_max_job_sizes (
    tenant_id text PRIMARY KEY,
    max_job_sizes jsonb NOT NULL,
    told_at timestamptz NOT NULL
);

COMMENT ON TABLE worker_max_job_sizes IS 'The maximum Job size each tenant''s worker told last (worker.max_job_size.told:v1): a release check rejects a release whose node asks for more. No row while the tenant''s worker has told none.';
COMMENT ON COLUMN worker_max_job_sizes.max_job_sizes IS '{default, projects}, each amount {memory_bytes, cpu_millicores}; an amount left out has no maximum';
COMMENT ON COLUMN worker_max_job_sizes.told_at IS 'when execution-controller stored it, on its database''s clock; a row is replaced only by one told later';
