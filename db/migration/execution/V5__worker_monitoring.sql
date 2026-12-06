-- What every execution-controller instance exports about each worker, read
-- from the database so that an offline worker shows the same on every
-- instance, whichever instance held its connection.

-- The worker's version from its last Hello, the clock offset it last
-- reported, and when its lease was last taken or renewed.
ALTER TABLE worker_connections ADD COLUMN version text;
ALTER TABLE worker_connections ADD COLUMN clock_offset_seconds double precision;
ALTER TABLE worker_connections ADD COLUMN renewed_at timestamptz;

-- A lease taken before this column existed was last renewed a lease duration
-- (45 seconds) before it runs out, or, once released, no later than when its
-- connection closed.
UPDATE worker_connections
   SET renewed_at = coalesce(valid_until - interval '45 seconds', disconnected_since, connected_since);

COMMENT ON COLUMN worker_connections.version IS 'the worker''s release version from the Hello of its current or last connection; NULL for a build that is no release';
COMMENT ON COLUMN worker_connections.clock_offset_seconds IS 'the worker''s clock minus the database''s clock, in seconds, as the worker last reported it (positive: the worker is ahead); NULL until it reports one';
COMMENT ON COLUMN worker_connections.renewed_at IS 'when the worker''s lease was last taken or renewed, by the database''s clock; it stays when the connection closes';

-- worker_disconnects: how often each worker's connection ended, by why. The
-- execution-controller instance whose connection ended adds one, in the
-- statement that releases the lease, whether or not a newer connection took
-- the lease since; the older connection of a takeover, and a connection that
-- ended before Welcome, add none.
CREATE TABLE worker_disconnects (
    tenant_id varchar(255) NOT NULL,
    worker_id varchar(63)  NOT NULL,
    reason    text         NOT NULL,
    total     bigint       DEFAULT 0 NOT NULL,
    CONSTRAINT worker_disconnects_pkey PRIMARY KEY (tenant_id, worker_id, reason),
    CONSTRAINT worker_disconnects_total_check CHECK (total >= 0)
);

COMMENT ON TABLE worker_disconnects IS 'how many times each worker''s connection ended, by reason; the instance that held the connection counts it when it releases the lease';
COMMENT ON COLUMN worker_disconnects.tenant_id IS 'the tenant of the worker';
COMMENT ON COLUMN worker_disconnects.worker_id IS 'the id of the worker';
COMMENT ON COLUMN worker_disconnects.reason IS 'why the connection ended: missed_heartbeats, worker_closed, shutdown, connection_max_age, worker_removed, stopped_reading, replaced or error';
COMMENT ON COLUMN worker_disconnects.total IS 'how many connections of the worker ended for this reason';

-- worker_offline_spells: how long each worker stayed without a working
-- connection, summed per histogram bucket. A connection that takes the lease
-- of a worker that had none records the spell that ends, in the statement
-- that takes the lease.
CREATE TABLE worker_offline_spells (
    tenant_id   varchar(255)     NOT NULL,
    worker_id   varchar(63)      NOT NULL,
    upper_bound double precision NOT NULL,
    spells      bigint           DEFAULT 0 NOT NULL,
    seconds     double precision DEFAULT 0 NOT NULL,
    CONSTRAINT worker_offline_spells_pkey PRIMARY KEY (tenant_id, worker_id, upper_bound),
    CONSTRAINT worker_offline_spells_spells_check CHECK (spells >= 0),
    CONSTRAINT worker_offline_spells_seconds_check CHECK (seconds >= 0)
);

COMMENT ON TABLE worker_offline_spells IS 'how long each worker stayed without a working connection: per histogram bucket, the spells that ended in it and their summed seconds';
COMMENT ON COLUMN worker_offline_spells.tenant_id IS 'the tenant of the worker';
COMMENT ON COLUMN worker_offline_spells.worker_id IS 'the id of the worker';
COMMENT ON COLUMN worker_offline_spells.upper_bound IS 'the bucket''s upper bound in seconds (Infinity for the last bucket); a spell counts in the smallest bucket whose bound it does not exceed';
COMMENT ON COLUMN worker_offline_spells.spells IS 'how many offline spells of the worker fell in this bucket';
COMMENT ON COLUMN worker_offline_spells.seconds IS 'the summed length of those spells, in seconds';
