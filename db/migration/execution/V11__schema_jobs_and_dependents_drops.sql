-- A release check's candidate schema is created and dropped by a schema Job,
-- and the objects an operator acknowledged are dropped after a late-binding
-- seed load by a dependents drop; each try of either is an attempt the worker
-- runs, recorded as a deployment of its own mode.
ALTER TABLE deployments DROP CONSTRAINT deployments_mode_check;
ALTER TABLE deployments ADD CONSTRAINT deployments_mode_check
    CHECK (mode IN ('production', 'validation', 'seed_build', 'compile', 'schema_create', 'schema_drop', 'dependents_drop'));

-- A dependents drop belongs to a task's attempt, not to a release check: it
-- names the seed it drops for, and no release.
ALTER TABLE deployments DROP CONSTRAINT deployments_candidate_identity_check;
ALTER TABLE deployments ADD CONSTRAINT deployments_candidate_identity_check
    CHECK (mode IN ('production', 'dependents_drop') OR (release_id IS NOT NULL AND node_id IS NOT NULL));

-- A release check leg's row waits behind a gate until its candidate schema
-- exists: gated, holding no Job capacity.
ALTER TABLE deployments DROP CONSTRAINT deployments_status_check;
ALTER TABLE deployments ADD CONSTRAINT deployments_status_check
    CHECK (status IN ('pending', 'blocked', 'gated', 'reserved', 'starting', 'running', 'terminating', 'done', 'failed', 'skipped'));

-- A dependents drop the seed load stopped waiting for has its unsent Run
-- withdrawn.
ALTER TABLE worker_intents DROP CONSTRAINT worker_intents_withdrawn_because_check;
ALTER TABLE worker_intents ADD CONSTRAINT worker_intents_withdrawn_because_check
    CHECK (withdrawn_because IN ('run_cancelled', 'worker_offline', 'control_plane_unavailable', 'drop_overdue'));

-- The dependents drops still awaited, which the overdue check reads every few
-- seconds.
CREATE INDEX idx_deployments_awaited_drops ON deployments (created_at)
    WHERE mode = 'dependents_drop' AND status IN ('starting', 'running');

COMMENT ON COLUMN deployments.mode IS 'what the deployment runs: production (an attempt of a task), validation, seed_build or compile (a release check leg''s node), schema_create or schema_drop (one try of the schema Job that creates or drops a release check''s candidate schema) or dependents_drop (one try of the drop of the objects an operator acknowledged, after a late-binding seed load)';
COMMENT ON COLUMN deployments.status IS 'where the deployment is: pending, blocked (waiting for its in-leg upstreams), gated (waiting for its candidate schema), reserved, starting, running, terminating (holding Job capacity), done, failed or skipped';
COMMENT ON COLUMN worker_intents.withdrawn_because IS 'why the intent was withdrawn, a word of the intent_withdrawal_reason vocabulary (pkg/streams/contract.yaml): run_cancelled (its run was cancelled first), worker_offline (still unsent 30 seconds after its start-by time while the worker had no connection), control_plane_unavailable (still unsent then because continuo''s control plane could not deliver it) or drop_overdue (a dependents drop still unsent when its seed load stopped waiting for it)';
