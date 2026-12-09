-- A Run's recipe names each file its Job reads or writes by an id, never by
-- where the file is stored. The Run intent keeps where execution-controller
-- keeps each one, which it reads when the worker asks for an input (Fetch) or
-- hands over an output (Deliver).
ALTER TABLE worker_intents ADD COLUMN files jsonb;

COMMENT ON COLUMN worker_intents.files IS 'where execution-controller keeps each file the Run''s recipe names, by the recipe''s id for it: {"<id>": {"location": "s3://bucket/key", "output": true|false}}; NULL for a Run whose recipe names no file or for an intent of another kind';
