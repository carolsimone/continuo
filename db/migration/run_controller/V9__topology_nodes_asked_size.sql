ALTER TABLE topology_nodes
    ADD COLUMN memory_bytes bigint,
    ADD COLUMN cpu_millicores bigint;

COMMENT ON COLUMN topology_nodes.memory_bytes IS 'The memory, in bytes, the node''s contract asks for its Jobs in this release: their memory request and limit; NULL when it asks for none';
COMMENT ON COLUMN topology_nodes.cpu_millicores IS 'The CPU, in thousandths of a core, the node''s contract asks for its Jobs in this release: their CPU request; NULL when it asks for none';
