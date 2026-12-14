-- A release check asks, before it plans its candidate build, which of the
-- tables it may build from their production shape production holds: one
-- table check row per project, whose Job asks with the project's own login.
-- The leg's result is emitted once, like every other leg's.
ALTER TABLE deployments DROP CONSTRAINT deployments_mode_check;
ALTER TABLE deployments ADD CONSTRAINT deployments_mode_check
    CHECK (mode IN ('production', 'validation', 'seed_build', 'compile', 'table_check', 'schema_create', 'schema_drop', 'dependents_drop'));

ALTER TABLE validation_aggregates DROP CONSTRAINT validation_aggregates_mode_check;
ALTER TABLE validation_aggregates ADD CONSTRAINT validation_aggregates_mode_check
    CHECK (mode IN ('validation', 'seed_build', 'compile', 'table_check'));

-- A table check row is a release check leg's row: one per release, project
-- and leg, found by its release like the others.
DROP INDEX idx_deployments_candidate_release;
CREATE INDEX idx_deployments_candidate_release ON deployments (release_id, mode) WHERE mode IN ('validation', 'seed_build', 'compile', 'table_check');

DROP INDEX uq_deployments_candidate_release_node_mode;
CREATE UNIQUE INDEX uq_deployments_candidate_release_node_mode ON deployments (release_id, node_id, mode) WHERE mode IN ('validation', 'seed_build', 'compile', 'table_check');
