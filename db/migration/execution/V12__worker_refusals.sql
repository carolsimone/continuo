-- worker_refusals: how many attempts each worker refused (an exit record whose
-- ending is refused), by the worker_refusal word of the rule. The transaction that first stores a
-- refused exit record adds one; the record stored again adds none.
CREATE TABLE worker_refusals (
    tenant_id varchar(255) NOT NULL,
    worker_id varchar(63)  NOT NULL,
    rule      text         NOT NULL,
    total     bigint       DEFAULT 0 NOT NULL,
    CONSTRAINT worker_refusals_pkey PRIMARY KEY (tenant_id, worker_id, rule),
    CONSTRAINT worker_refusals_total_check CHECK (total >= 0)
);

COMMENT ON TABLE worker_refusals IS 'how many attempts each worker refused (an exit record whose ending is refused), by rule; counted in the transaction that first stores the refused exit record';
COMMENT ON COLUMN worker_refusals.tenant_id IS 'the tenant of the worker';
COMMENT ON COLUMN worker_refusals.worker_id IS 'the id of the worker';
COMMENT ON COLUMN worker_refusals.rule IS 'the worker_refusal word of the rule the Run broke, such as image_without_digest or recipe_unsupported';
COMMENT ON COLUMN worker_refusals.total IS 'how many attempts of the worker were refused for this rule';
