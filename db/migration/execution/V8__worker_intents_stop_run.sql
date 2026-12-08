-- One more kind of intent: stop_run (end every attempt of one run, and refuse
-- any later Run of it: the worker deletes the run's Jobs and waits until no
-- pod of them can run again). A StopRun is about a run, not one attempt: it
-- names the run and the attempts execution-controller awaits an exit record
-- of, and no deployment.
ALTER TABLE worker_intents ALTER COLUMN deployment_id DROP NOT NULL;
ALTER TABLE worker_intents ADD COLUMN run_id uuid;
ALTER TABLE worker_intents ADD COLUMN attempts uuid[];

ALTER TABLE worker_intents DROP CONSTRAINT worker_intents_kind_check;
ALTER TABLE worker_intents ADD CONSTRAINT worker_intents_kind_check CHECK (kind IN ('run', 'stop', 'claim', 'stop_run'));
ALTER TABLE worker_intents ADD CONSTRAINT worker_intents_stop_run_fields_check
    CHECK ((kind = 'stop_run') = (deployment_id IS NULL)
       AND (kind = 'stop_run') = (run_id IS NOT NULL)
       AND (kind = 'stop_run') = (attempts IS NOT NULL));

-- A worker has at most one unsent StopRun of a run: a cancel of the run
-- repeated adds its attempts to it while it is unsent, and writes a new one
-- once it was sent.
CREATE UNIQUE INDEX uq_worker_intents_stop_run ON worker_intents (tenant_id, worker_id, run_id)
    WHERE kind = 'stop_run' AND number IS NULL AND withdrawn_at IS NULL;

COMMENT ON COLUMN worker_intents.kind IS 'what the intent asks: run (run the attempt with this recipe), stop (end the attempt: delete its Job and wait until its pods are gone), claim (tell what the worker holds of the attempt, and start nothing) or stop_run (end every attempt of the run and refuse any later Run of it)';
COMMENT ON COLUMN worker_intents.deployment_id IS 'the attempt the intent is about; NULL for a stop_run, which is about a run';
COMMENT ON COLUMN worker_intents.run_id IS 'the run a stop_run ends; NULL for every other kind';
COMMENT ON COLUMN worker_intents.attempts IS 'the attempts (deployment ids) of the run a stop_run names: those execution-controller awaits an exit record of; NULL for every other kind';
COMMENT ON COLUMN worker_intents.withdrawn_because IS 'why the intent was withdrawn, a word of the intent_withdrawal_reason vocabulary (pkg/streams/contract.yaml): run_cancelled (its run was cancelled first)';
