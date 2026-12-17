ALTER TABLE runs ALTER COLUMN created_at DROP DEFAULT;

ALTER TABLE task_attempts ALTER COLUMN dispatched_at DROP DEFAULT;

COMMENT ON COLUMN runs.created_at IS 'When the run was created, on run-controller''s clock; the database stamps no time of a run, so a row written without it is refused';

COMMENT ON COLUMN runs.started_at IS 'When the run started, on run-controller''s clock: never before created_at, as valid_timestamps checks; NULL until it starts';

COMMENT ON COLUMN runs.completed_at IS 'When the run ended, on run-controller''s clock: never before started_at, as valid_timestamps checks; NULL until it ends';

COMMENT ON COLUMN task_attempts.dispatched_at IS 'When run-controller dispatched the attempt, on its own clock; for an attempt a refusal stored, never dispatched, when it was refused. The database stamps no time of an attempt, so a row written without it is refused';

COMMENT ON COLUMN task_attempts.last_report_at IS 'When run-controller last saved the attempt, on its own clock: at each report it records and when a refusal stores the attempt; it never moves backwards. NULL on an attempt it has only dispatched';
