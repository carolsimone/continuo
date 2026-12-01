ALTER TABLE tasks ADD COLUMN overrides_full_refresh_setting boolean DEFAULT false NOT NULL;

COMMENT ON COLUMN tasks.overrides_full_refresh_setting IS 'True on the task of a seed whose load drops its table although its +full_refresh: false keeps it on every other load: an operator''s full refresh. Every dispatch of the task carries it. False on every other task.';
