ALTER TABLE topology_nodes
    ADD COLUMN mode_type text DEFAULT '' NOT NULL;

COMMENT ON COLUMN topology_nodes.mode_type IS 'How a Python node writes its rows into its table in this release: replace, append or upsert; empty for every other node, and for a node of a release promoted by a version that did not state it';

COMMENT ON TABLE view_outages IS 'One row per view dropped (missing) or left stale (stale) by the load of a seed, or by the run of a Python node, that created its table again, from the commit of that task''s success until a task of the view succeeds.';
COMMENT ON COLUMN view_outages.seed_key IS 'The seed or the Python node whose task created again the table the view reads.';
COMMENT ON COLUMN tasks.rebuild_seed_key IS 'The seed or the Python node whose task drops, or may leave stale, the relation this task rebuilds; empty for every other task.';
