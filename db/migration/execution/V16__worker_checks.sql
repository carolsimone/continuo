-- worker_connections.checks: the last result of each of the worker's checks,
-- as the worker reported it on its current or last connection, in the order
-- of the worker_check vocabulary: a JSON array of objects with check (a
-- worker_check word), passed, problem (why it failed, or why it has not run
-- yet; empty when it passed), checked_at (when it last ended, null until it
-- ran once) and running. NULL until the worker reports any.
ALTER TABLE worker_connections ADD COLUMN checks jsonb;

COMMENT ON COLUMN worker_connections.checks IS 'the last result of each of the worker''s checks, as it reported them on its current or last connection: a JSON array of {check, passed, problem, checked_at, running}, in the order of the worker_check vocabulary; NULL until it reports any';
COMMENT ON COLUMN worker_connections.failed_check IS 'the first check (a worker_check word) that keeps the worker from taking work, as it reported it on its current or last connection; NULL while it is ready';

-- worker_check_requests: a person's ask, from the worker page, that a worker
-- run its checks again; one row per worker, its latest ask. The
-- execution-controller instance that holds the worker's lease sends the
-- worker RunChecks and records when, now or when the worker next connects.
-- Each ask notifies the channel worker_check_requests when it commits, so
-- the instance that holds the lease sends it at once.
CREATE TABLE worker_check_requests (
    tenant_id    varchar(255) NOT NULL,
    worker_id    varchar(63)  NOT NULL,
    requested_at timestamptz  NOT NULL,
    sent_at      timestamptz,
    CONSTRAINT worker_check_requests_pkey PRIMARY KEY (tenant_id, worker_id),
    CONSTRAINT worker_check_requests_worker_fkey FOREIGN KEY (tenant_id, worker_id)
        REFERENCES worker_connections (tenant_id, worker_id) ON DELETE CASCADE
);

CREATE TRIGGER worker_check_requests_notify AFTER INSERT OR UPDATE OF requested_at ON worker_check_requests
    FOR EACH STATEMENT EXECUTE FUNCTION continuo_outbox_notify();

COMMENT ON TABLE worker_check_requests IS 'a person''s latest ask that a worker run its checks again; the instance that holds the worker''s lease sends RunChecks and sets sent_at; an ask notifies the channel worker_check_requests';
COMMENT ON COLUMN worker_check_requests.tenant_id IS 'the tenant of the worker';
COMMENT ON COLUMN worker_check_requests.worker_id IS 'the worker asked to run its checks again';
COMMENT ON COLUMN worker_check_requests.requested_at IS 'when a person last asked';
COMMENT ON COLUMN worker_check_requests.sent_at IS 'when the instance that holds the worker''s lease sent the worker RunChecks for the latest ask; NULL while it is not sent';
