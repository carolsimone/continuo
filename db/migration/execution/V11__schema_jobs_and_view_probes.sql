-- A release check's candidate schema is created and dropped by a schema Job,
-- and a seed load's views are probed by a view probe; each try of either is
-- an attempt the worker runs, recorded as a deployment of its own mode.
ALTER TABLE deployments DROP CONSTRAINT deployments_mode_check;
ALTER TABLE deployments ADD CONSTRAINT deployments_mode_check
    CHECK (mode IN ('production', 'validation', 'seed_build', 'compile', 'schema_create', 'schema_drop', 'view_probe'));

-- A view probe belongs to a task's attempt, not to a release check: it names
-- the node it probes for, and no release.
ALTER TABLE deployments DROP CONSTRAINT deployments_candidate_identity_check;
ALTER TABLE deployments ADD CONSTRAINT deployments_candidate_identity_check
    CHECK (mode IN ('production', 'view_probe') OR (release_id IS NOT NULL AND node_id IS NOT NULL));

-- A release check leg's row waits behind a gate until its candidate schema
-- exists: gated, holding no Job capacity.
ALTER TABLE deployments DROP CONSTRAINT deployments_status_check;
ALTER TABLE deployments ADD CONSTRAINT deployments_status_check
    CHECK (status IN ('pending', 'blocked', 'gated', 'reserved', 'starting', 'running', 'terminating', 'done', 'failed', 'skipped'));

-- A view probe the seed load stopped waiting for has its unsent Run withdrawn.
ALTER TABLE worker_intents DROP CONSTRAINT worker_intents_withdrawn_because_check;
ALTER TABLE worker_intents ADD CONSTRAINT worker_intents_withdrawn_because_check
    CHECK (withdrawn_because IN ('run_cancelled', 'worker_offline', 'control_plane_unavailable', 'probe_overdue'));

-- The view probes still awaited, which the overdue check reads every few
-- seconds.
CREATE INDEX idx_deployments_awaited_probes ON deployments (created_at)
    WHERE mode = 'view_probe' AND status IN ('starting', 'running');

COMMENT ON COLUMN deployments.mode IS 'what the deployment runs: production (an attempt of a task), validation, seed_build or compile (a release check leg''s node), schema_create or schema_drop (one try of the schema Job that creates or drops a release check''s candidate schema) or view_probe (one try of the probe of the views a seed load may have left stale)';
COMMENT ON COLUMN deployments.status IS 'where the deployment is: pending, blocked (waiting for its in-leg upstreams), gated (waiting for its candidate schema), reserved, starting, running, terminating (holding Job capacity), done, failed or skipped';
COMMENT ON COLUMN worker_intents.withdrawn_because IS 'why the intent was withdrawn, a word of the intent_withdrawal_reason vocabulary (pkg/streams/contract.yaml): run_cancelled (its run was cancelled first), worker_offline (still unsent 30 seconds after its start-by time while the worker had no connection), control_plane_unavailable (still unsent then because continuo''s control plane could not deliver it) or probe_overdue (a view probe still unsent when its seed load stopped waiting for it)';
