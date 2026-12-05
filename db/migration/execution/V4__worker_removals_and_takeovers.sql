-- worker_removals: the deny list. A worker named here is refused at its next
-- registration, connection and certificate renewal, and the
-- execution-controller instance that holds its connection closes it: each
-- insert notifies the channel worker_removals when it commits, and every
-- instance also leaves out a removed worker when it renews the leases it
-- holds, every heartbeat interval. Deleting the row lets the worker in again.
CREATE TABLE worker_removals (
    tenant_id  varchar(255) NOT NULL,
    worker_id  varchar(63)  NOT NULL,
    removed_at timestamptz  DEFAULT now() NOT NULL,
    CONSTRAINT worker_removals_pkey PRIMARY KEY (tenant_id, worker_id)
);

CREATE TRIGGER worker_removals_notify AFTER INSERT ON worker_removals FOR EACH STATEMENT EXECUTE FUNCTION continuo_outbox_notify();

COMMENT ON TABLE worker_removals IS 'the deny list of removed workers: each is refused at its next registration, connection and certificate renewal, and its live connection is closed; an insert notifies the channel worker_removals';
COMMENT ON COLUMN worker_removals.tenant_id IS 'the tenant of the removed worker';
COMMENT ON COLUMN worker_removals.worker_id IS 'the id of the removed worker';
COMMENT ON COLUMN worker_removals.removed_at IS 'when the worker was removed';

-- A takeover: a connection kept sending messages after a newer connection
-- took the worker's lease, so two processes hold the worker's key. The
-- execution-controller instance that held the older connection counts it.
ALTER TABLE worker_connections ADD COLUMN takeovers bigint DEFAULT 0 NOT NULL;
ALTER TABLE worker_connections ADD CONSTRAINT worker_connections_takeovers_check CHECK (takeovers >= 0);

COMMENT ON COLUMN worker_connections.takeovers IS 'how many times a connection of the worker kept sending messages, and stayed open, after a newer connection took its lease: two processes hold the worker''s key';
