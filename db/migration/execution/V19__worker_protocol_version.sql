-- worker_connections.protocol_version: the version of the worker protocol
-- execution-controller speaks with the worker on its current or last
-- connection, the newest both sides know, which tells what its Jobs may hold.
-- NULL until a connection taken with this column names one; execution-controller
-- then gives the worker the Jobs the oldest version it takes a worker of knows.
ALTER TABLE worker_connections ADD COLUMN protocol_version integer;
ALTER TABLE worker_connections ADD CONSTRAINT worker_connections_protocol_version_check CHECK (protocol_version >= 1);

COMMENT ON COLUMN worker_connections.protocol_version IS 'the version of the worker protocol spoken with the worker on its current or last connection; NULL while none is recorded';
