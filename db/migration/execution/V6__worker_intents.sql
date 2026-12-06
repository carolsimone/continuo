-- An attempt execution-controller hands to the worker: the worker that runs
-- it, the latest time the worker may create its Job, and the ending and
-- digest of the worker's exit record once it is stored.
ALTER TABLE deployments ADD COLUMN worker_id varchar(63);
ALTER TABLE deployments ADD COLUMN start_by timestamptz;
ALTER TABLE deployments ADD COLUMN exit_ending text;
ALTER TABLE deployments ADD COLUMN exit_digest text;

COMMENT ON COLUMN deployments.worker_id IS 'the worker that runs the attempt; NULL for an attempt execution-controller runs itself, whose Job its own watch follows';
COMMENT ON COLUMN deployments.start_by IS 'the latest time the worker may create the attempt''s Job; NULL for an attempt execution-controller runs itself';
COMMENT ON COLUMN deployments.exit_ending IS 'the ending of the worker''s exit record (a worker_ending word), NULL until one is stored';
COMMENT ON COLUMN deployments.exit_digest IS 'the digest of the worker''s stored exit record, so a repeated record is recognised; NULL until one is stored';

-- The highest intent number given to a worker, so numbers stay without gaps
-- and keep rising even after old intents are gone.
ALTER TABLE worker_connections ADD COLUMN last_intent bigint DEFAULT 0 NOT NULL;
ALTER TABLE worker_connections ADD CONSTRAINT worker_connections_last_intent_check CHECK (last_intent >= 0);

COMMENT ON COLUMN worker_connections.last_intent IS 'the highest intent number given to the worker; the instance that holds the worker''s lease numbers the next intents from it, under the lease row''s lock';

-- worker_intents: what execution-controller asks a worker to do. An intent is
-- written in the transaction that decides it, with no number; the instance
-- that holds the worker's lease numbers it when it sends it. An intent that
-- has no number yet can be withdrawn: it was never sent.
CREATE TABLE worker_intents (
    id                bigint GENERATED ALWAYS AS IDENTITY,
    tenant_id         varchar(255) NOT NULL,
    worker_id         varchar(63)  NOT NULL,
    number            bigint,
    deployment_id     uuid         NOT NULL,
    kind              text         NOT NULL,
    start_by          timestamptz  NOT NULL,
    recipe            jsonb        NOT NULL,
    created_at        timestamptz  DEFAULT now() NOT NULL,
    numbered_at       timestamptz,
    withdrawn_at      timestamptz,
    withdrawn_because text,
    CONSTRAINT worker_intents_pkey PRIMARY KEY (id),
    CONSTRAINT worker_intents_kind_check CHECK (kind IN ('run')),
    CONSTRAINT worker_intents_number_check CHECK (number IS NULL OR number > 0),
    CONSTRAINT worker_intents_numbered_at_check CHECK ((number IS NULL) = (numbered_at IS NULL)),
    CONSTRAINT worker_intents_withdrawn_check CHECK ((withdrawn_at IS NULL) = (withdrawn_because IS NULL)),
    CONSTRAINT worker_intents_withdrawn_unsent_check CHECK (number IS NULL OR withdrawn_at IS NULL),
    CONSTRAINT worker_intents_withdrawn_because_check CHECK (withdrawn_because IN ('run_cancelled')),
    CONSTRAINT worker_intents_deployment_id_fkey FOREIGN KEY (deployment_id) REFERENCES deployments(id) ON DELETE CASCADE
);

-- A worker's numbers are unique; the instance holding its lease reads the
-- unsent intents, oldest first, and the numbered ones above a number.
CREATE UNIQUE INDEX uq_worker_intents_number ON worker_intents (tenant_id, worker_id, number) WHERE number IS NOT NULL;
CREATE INDEX idx_worker_intents_unsent ON worker_intents (tenant_id, worker_id, id) WHERE number IS NULL AND withdrawn_at IS NULL;
-- An attempt has one Run intent.
CREATE UNIQUE INDEX uq_worker_intents_run ON worker_intents (deployment_id) WHERE kind = 'run';

COMMENT ON TABLE worker_intents IS 'what execution-controller asks a worker to do: written unnumbered in the deciding transaction, numbered without gaps when the instance that holds the worker''s lease sends it, or withdrawn while it has no number';
COMMENT ON COLUMN worker_intents.tenant_id IS 'the tenant of the worker and of the attempt';
COMMENT ON COLUMN worker_intents.worker_id IS 'the worker the intent is for';
COMMENT ON COLUMN worker_intents.number IS 'the intent''s number among the worker''s intents, from 1 without gaps; NULL until it is sent';
COMMENT ON COLUMN worker_intents.deployment_id IS 'the attempt the intent is about';
COMMENT ON COLUMN worker_intents.kind IS 'what the intent asks: run (run the attempt with this recipe)';
COMMENT ON COLUMN worker_intents.start_by IS 'the latest time the worker may create the attempt''s Job';
COMMENT ON COLUMN worker_intents.recipe IS 'the recipe of the attempt''s Job (pkg/recipe JSON): its containers, images, commands, environment values, the names of the Secrets it reads, its folders and time limits; never a password';
COMMENT ON COLUMN worker_intents.created_at IS 'when the deciding transaction wrote the intent';
COMMENT ON COLUMN worker_intents.numbered_at IS 'when the intent got its number, just before it was sent';
COMMENT ON COLUMN worker_intents.withdrawn_at IS 'when the intent was withdrawn before it was sent; NULL while it stands';
COMMENT ON COLUMN worker_intents.withdrawn_because IS 'why the intent was withdrawn: run_cancelled (its run was cancelled first)';
