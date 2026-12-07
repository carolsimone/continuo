-- Two more kinds of intent: stop (end one attempt: delete its Job, wait until
-- its pods are gone) and claim (tell what the worker holds of one attempt, and
-- start nothing). Neither carries a recipe or a start-by time.
ALTER TABLE worker_intents ALTER COLUMN start_by DROP NOT NULL;
ALTER TABLE worker_intents ALTER COLUMN recipe DROP NOT NULL;

ALTER TABLE worker_intents DROP CONSTRAINT worker_intents_kind_check;
ALTER TABLE worker_intents ADD CONSTRAINT worker_intents_kind_check CHECK (kind IN ('run', 'stop', 'claim'));
ALTER TABLE worker_intents ADD CONSTRAINT worker_intents_run_fields_check
    CHECK ((kind = 'run') = (start_by IS NOT NULL AND recipe IS NOT NULL) AND (kind = 'run' OR (start_by IS NULL AND recipe IS NULL)));

-- An attempt is stopped once and claimed once.
CREATE UNIQUE INDEX uq_worker_intents_once ON worker_intents (deployment_id, kind) WHERE kind IN ('stop', 'claim');

COMMENT ON COLUMN worker_intents.kind IS 'what the intent asks: run (run the attempt with this recipe), stop (end the attempt: delete its Job and wait until its pods are gone) or claim (tell what the worker holds of the attempt, and start nothing)';
COMMENT ON COLUMN worker_intents.start_by IS 'the latest time the worker may create the attempt''s Job; NULL for every kind but run';
COMMENT ON COLUMN worker_intents.recipe IS 'the recipe of the attempt''s Job (pkg/recipe JSON): its containers, images, commands, environment values, the names of the Secrets it reads, its folders and time limits; never a password; NULL for every kind but run';
