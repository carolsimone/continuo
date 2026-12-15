ALTER TABLE release_checks DROP CONSTRAINT release_checks_status_check;

ALTER TABLE release_checks ADD CONSTRAINT release_checks_status_check CHECK ((status IN ('received', 'compiling', 'parsing', 'checking_tables', 'seed_building', 'validating', 'promoted', 'rejected', 'superseded', 'passed', 'failed')));

DROP INDEX idx_release_checks_active;

CREATE INDEX idx_release_checks_active ON release_checks (created_at) WHERE status IN ('received', 'compiling', 'parsing', 'checking_tables', 'seed_building', 'validating');

ALTER TABLE release_checks ADD COLUMN missing_production_tables text[];

COMMENT ON COLUMN release_checks.missing_production_tables IS 'The node ids the check''s table check found production has no table for, sorted; the check builds each of them from its code instead of from its production shape, and every leg plans from this list. NULL when no table check answered (the check copies no table, or it has not got that far); empty when production holds every table it asked about.';
