ALTER TABLE topology_nodes
    ADD COLUMN mode_type text DEFAULT '' NOT NULL;

COMMENT ON COLUMN topology_nodes.mode_type IS 'How a Python node writes its rows into its table in this release: replace, append or upsert; empty for every other node, and for a node of a release promoted by a version that did not state it';
