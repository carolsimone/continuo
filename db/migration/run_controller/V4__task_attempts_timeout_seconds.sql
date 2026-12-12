ALTER TABLE task_attempts ADD COLUMN timeout_seconds bigint;

COMMENT ON COLUMN task_attempts.timeout_seconds IS 'How long the attempt''s container may run, in seconds, decided at its dispatch (its node''s declared timeout in the run''s release, else TASK_TIMEOUT_SECONDS). Every later message about the attempt carries it: a question of the attempt reconcile and a cancel sent again. NULL when the attempt stores none, as a refused attempt, which is never dispatched.';
