-- execution-controller fails a Run still unanswered 30 seconds after its
-- start-by time, and withdraws it when it was never sent, with the reason the
-- attempt fails for: worker_offline (the worker had no connection) or
-- control_plane_unavailable (continuo's control plane could not deliver it).
ALTER TABLE worker_intents DROP CONSTRAINT worker_intents_withdrawn_because_check;
ALTER TABLE worker_intents ADD CONSTRAINT worker_intents_withdrawn_because_check
    CHECK (withdrawn_because IN ('run_cancelled', 'worker_offline', 'control_plane_unavailable'));

COMMENT ON COLUMN worker_intents.withdrawn_because IS 'why the intent was withdrawn, a word of the intent_withdrawal_reason vocabulary (pkg/streams/contract.yaml): run_cancelled (its run was cancelled first), worker_offline (still unsent 30 seconds after its start-by time while the worker had no connection) or control_plane_unavailable (still unsent then because continuo''s control plane could not deliver it)';
