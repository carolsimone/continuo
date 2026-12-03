-- worker_connections: one row per worker, its lease. The execution-controller
-- instance whose connection the worker holds is held_by_instance, and the
-- lease is good until valid_until, by the database's clock. A connection that
-- takes the lease raises epoch; an instance that sees its connection close
-- clears held_by_instance and valid_until and writes disconnected_since.
CREATE TABLE worker_connections (
    tenant_id          varchar(255) NOT NULL,
    worker_id          varchar(63)  NOT NULL,
    held_by_instance   text,
    epoch              bigint       DEFAULT 0 NOT NULL,
    connected_since    timestamptz,
    disconnected_since timestamptz,
    from_address       text,
    valid_until        timestamptz,
    done_up_to         bigint       DEFAULT 0 NOT NULL,
    ready              boolean      DEFAULT false NOT NULL,
    failed_check       text,
    CONSTRAINT worker_connections_pkey PRIMARY KEY (tenant_id, worker_id),
    CONSTRAINT worker_connections_epoch_check CHECK (epoch >= 0),
    CONSTRAINT worker_connections_done_up_to_check CHECK (done_up_to >= 0),
    CONSTRAINT worker_connections_held_has_valid_until CHECK ((held_by_instance IS NULL) = (valid_until IS NULL))
);

-- The renewal of every lease one instance holds reads its rows by instance.
CREATE INDEX idx_worker_connections_held_by_instance ON worker_connections (held_by_instance)
    WHERE held_by_instance IS NOT NULL;

COMMENT ON TABLE worker_connections IS 'a worker''s lease: which execution-controller instance holds the worker''s connection, its epoch and until when it holds; a row whose valid_until is NULL or past has no working connection';
COMMENT ON COLUMN worker_connections.tenant_id IS 'the tenant the worker''s certificate names';
COMMENT ON COLUMN worker_connections.worker_id IS 'the worker''s id, as its certificate names it';
COMMENT ON COLUMN worker_connections.held_by_instance IS 'the execution-controller instance (its pod name) whose connection the worker holds; NULL while no instance holds one';
COMMENT ON COLUMN worker_connections.epoch IS 'raised each time a connection takes the lease; an instance holding an older epoch may no longer write for the worker';
COMMENT ON COLUMN worker_connections.connected_since IS 'when the current or last connection took the lease';
COMMENT ON COLUMN worker_connections.disconnected_since IS 'when the instance holding the last connection saw it close; NULL while a connection holds the lease';
COMMENT ON COLUMN worker_connections.from_address IS 'the source address of the current or last connection, as execution-controller saw it (behind a proxy, the proxy''s)';
COMMENT ON COLUMN worker_connections.valid_until IS 'the lease holds until this time, by the database''s clock; the holder moves it on with every heartbeat interval';
COMMENT ON COLUMN worker_connections.done_up_to IS 'the highest intent number the worker has acted on, as execution-controller saved it; a new connection gets it in Welcome';
COMMENT ON COLUMN worker_connections.ready IS 'the worker''s readiness, as it reported it on its current or last connection';
COMMENT ON COLUMN worker_connections.failed_check IS 'the first start-up check that failed on the worker''s current or last connection, NULL when none did';
